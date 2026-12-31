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

#include <Columns/ColumnArray.h>
#include <Common/Checksum.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/UTF8Helpers.h>
#include <Core/ColumnWithTypeAndName.h>
#include <IO/BaseFile/PosixRandomAccessFile.h>
#include <IO/BaseFile/PosixWritableFile.h>
#include <IO/BaseFile/RateLimiter.h>
#include <IO/Endian.h>
#include <Interpreters/Context.h>
#include <Poco/DirectoryIterator.h>
#include <Storages/DeltaMerge/DMContext.h>
#include <Storages/DeltaMerge/DeltaMergeStore.h>
#include <Storages/DeltaMerge/File/DMFileBlockInputStream.h>
#include <Storages/DeltaMerge/File/DMFileBlockOutputStream.h>
#include <Storages/DeltaMerge/File/DMFilePackFilter.h>
#include <Storages/DeltaMerge/File/DMFileWriter.h>
#include <Storages/DeltaMerge/Filter/Like.h>
#include <Storages/DeltaMerge/Range.h>
#include <Storages/DeltaMerge/RowKeyRange.h>
#include <Storages/DeltaMerge/ScanContext.h>
#include <Storages/DeltaMerge/StoragePool/StoragePool.h>
#include <Storages/DeltaMerge/tests/DMTestEnv.h>
#include <Storages/FormatVersion.h>
#include <Storages/PathPool.h>
#include <Storages/S3/S3Common.h>
#include <TestUtils/FunctionTestUtils.h>
#include <TestUtils/InputStreamTestUtils.h>
#include <TestUtils/TiFlashStorageTestBasic.h>
#include <TestUtils/TiFlashTestBasic.h>
#include <common/types.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <magic_enum.hpp>
#include <random>
#include <vector>

namespace ProfileEvents
{
extern const Event DMFileNGramBloomReadBytes;
extern const Event WriteBufferFromFileDescriptorWrite;
extern const Event DMFileNGramBloomRangeSkips;
} // namespace ProfileEvents

namespace DB
{
namespace ErrorCodes
{
extern const int CORRUPTED_DATA;
}
namespace FailPoints
{
extern const char exception_before_dmfile_remove_encryption[];
extern const char exception_before_dmfile_remove_from_disk[];
} // namespace FailPoints
} // namespace DB

namespace DB::DM::tests
{
enum class DMFileMode
{
    DirectoryLegacy,
    DirectoryChecksum,
    DirectoryMetaV2,
};

String paramToString(const ::testing::TestParamInfo<DMFileMode> & info)
{
    return String{magic_enum::enum_name(info.param)};
}

static inline std::optional<DMChecksumConfig> createConfiguration(DMFileMode mode)
{
    return (mode != DMFileMode::DirectoryLegacy ? std::make_optional<DMChecksumConfig>() : std::nullopt);
}

inline static DMFileFormat::Version modeToVersion(DMFileMode mode)
{
    switch (mode)
    {
    case DMFileMode::DirectoryLegacy:
        return DMFileFormat::V1;
    case DMFileMode::DirectoryChecksum:
        return DMFileFormat::V2;
    case DMFileMode::DirectoryMetaV2: // here we just test without s3, for s3 we will test in gtest_s3file.cpp
        return DMFileFormat::V3;
    }
}

using DMFileBlockOutputStreamPtr = std::shared_ptr<DMFileBlockOutputStream>;
using DMFileBlockInputStreamPtr = std::shared_ptr<DMFileBlockInputStream>;

class DMFileMetaV2Test : public DB::base::TiFlashStorageTestBasic
{
public:
    DMFileMetaV2Test()
        : dm_file(nullptr)
    {}

    static void SetUpTestCase() {}

    void SetUp() override
    {
        TiFlashStorageTestBasic::SetUp();

        auto configuration = createConfiguration(DMFileMode::DirectoryMetaV2);
        parent_path = TiFlashStorageTestBasic::getTemporaryPath();
        path_pool = std::make_shared<StoragePathPool>(db_context->getPathPool().withTable("test", "DMFileTest", false));
        storage_pool = std::make_shared<StoragePool>(*db_context, NullspaceID, /*ns_id*/ 100, *path_pool, "test.t1");
        dm_file = DMFile::create(
            1,
            parent_path,
            std::move(configuration),
            128 * 1024,
            16 * 1024 * 1024,
            NullspaceID,
            modeToVersion(DMFileMode::DirectoryMetaV2));
        table_columns = std::make_shared<ColumnDefines>();
        column_cache = std::make_shared<ColumnCache>();

        DB::tests::TiFlashTestEnv::disableS3Config();

        reload();
    }

    // Update dm_context.
    void reload(const ColumnDefinesPtr & cols = DMTestEnv::getDefaultColumns())
    {
        TiFlashStorageTestBasic::reload();
        if (table_columns != cols)
            *table_columns = *cols;
        *path_pool = db_context->getPathPool().withTable("test", "t1", false);
        dm_context = DMContext::createUnique(
            *db_context,
            path_pool,
            storage_pool,
            /*min_version_*/ 0,
            NullspaceID,
            /*physical_table_id*/ 100,
            /*pk_col_id*/ 0,
            false,
            1,
            db_context->getSettingsRef());
    }

    DMFilePtr restoreDMFile()
    {
        auto file_id = dm_file->fileId();
        auto page_id = dm_file->pageId();
        auto parent_path = dm_file->parentPath();
        auto file_provider = dbContext().getFileProvider();
        return DMFile::restore(file_provider, file_id, page_id, parent_path, DMFileMeta::ReadMode::all());
    }

    DMContext & dmContext() { return *dm_context; }

    Context & dbContext() { return *db_context; }

    static void checkMergedFile(
        const DMFilePtr & dmfile,
        UInt64 merged_number,
        const std::set<String> & not_uploaded_files,
        std::set<String> & checked_fnames);
    static void checkColumnStats(const DMFilePtr & dmfile1, const DMFilePtr & dmfile2);

    static void breakFileMetaV2File(const DMFilePtr & dmfile)
    {
        PosixWritableFile file(dmfile->metav2Path(/* meta_version= */ 0), false, -1, 0666);
        String s = "hello";
        auto n = file.pwrite(s.data(), s.size(), 0);
        ASSERT_EQ(n, s.size());
    }

    static void skipFirstPack(SkippableBlockInputStreamPtr & stream_)
    {
        const auto stream = std::dynamic_pointer_cast<DMFileBlockInputStream>(stream_);
        const auto & pack_stats = stream->reader.dmfile->getPackStats();
        auto [pack_id, pack_count, res, rows] = stream->reader.read_block_infos.front();
        stream->reader.read_block_infos.pop_front();
        stream->reader.read_block_infos
            .emplace_front(pack_id + 1, pack_count - 1, res, rows - pack_stats[pack_id].rows);
        stream->reader.read_block_infos.emplace_front(pack_id, 1, res, pack_stats[pack_id].rows);
        ASSERT_EQ(stream->skipNextBlock(), pack_stats[pack_id].rows);
    }

protected:
    std::unique_ptr<DMContext> dm_context;
    /// all these var live as ref in dm_context
    std::shared_ptr<StoragePathPool> path_pool;
    std::shared_ptr<StoragePool> storage_pool;
    ColumnDefinesPtr table_columns;
    DeltaMergeStore::Settings settings;

protected:
    String parent_path;
    DMFilePtr dm_file;
    ColumnCachePtr column_cache;
};

void DMFileMetaV2Test::checkMergedFile(
    const DMFilePtr & dmfile,
    UInt64 merged_number,
    const std::set<String> & not_uploaded_files,
    std::set<String> & checked_fnames)
{
    const auto * dmfile_meta = typeid_cast<const DMFileMetaV2 *>(dmfile->meta.get());
    ASSERT_TRUE(dmfile_meta != nullptr);
    auto merged_filename = dmfile_meta->mergedPath(merged_number);
    auto merged_file = PosixRandomAccessFile::create(merged_filename);

    for (const auto & fname : not_uploaded_files)
    {
        auto itr = dmfile_meta->merged_sub_file_infos.find(fname);
        ASSERT_NE(itr, dmfile_meta->merged_sub_file_infos.end());
        if (itr->second.number != merged_number)
        {
            continue;
        }
        checked_fnames.insert(fname);

        String merged_data;
        {
            merged_data.resize(itr->second.size);
            auto n = merged_file->pread(merged_data.data(), itr->second.size, itr->second.offset);
            ASSERT_EQ(n, itr->second.size);
        }

        String sub_data;
        {
            auto sub_path = fmt::format("{}/{}", dmfile->path(), fname);
            auto sub_fsize = std::filesystem::file_size(sub_path);
            ASSERT_EQ(sub_fsize, itr->second.size);
            auto sub_file = PosixRandomAccessFile::create(sub_path);
            sub_data.resize(sub_fsize);
            auto n = sub_file->pread(sub_data.data(), sub_fsize, 0);
            ASSERT_EQ(n, sub_fsize);
        }
        ASSERT_EQ(merged_data, sub_data);
    }
}

void DMFileMetaV2Test::checkColumnStats(const DMFilePtr & dmfile1, const DMFilePtr & dmfile2)
{
    const auto & col_defs = dmfile1->getColumnDefines();
    for (const auto & col_def : col_defs)
    {
        const auto & col_stat1 = dmfile1->getColumnStat(col_def.id);
        const auto & col_stat2 = dmfile2->getColumnStat(col_def.id);
        ASSERT_DOUBLE_EQ(col_stat1.avg_size, col_stat2.avg_size);
        ASSERT_EQ(col_stat1.col_id, col_stat2.col_id);
        ASSERT_EQ(col_stat1.type->getName(), col_stat2.type->getName());
        ASSERT_GT(col_stat1.serialized_bytes, col_stat2.serialized_bytes); // v3 without mrk

        ASSERT_EQ(col_stat2.serialized_bytes, col_stat2.data_bytes + col_stat2.nullmap_data_bytes) << fmt::format(
            "data_bytes={} nullmap_data_bytes={} col_id={} type={}",
            col_stat2.data_bytes,
            col_stat2.nullmap_data_bytes,
            col_stat2.col_id,
            col_stat2.type->getName());

        ASSERT_EQ(
            dmfile1->colDataSize(col_def.id, DMFile::ColDataType::Elements),
            dmfile2->colDataSize(col_def.id, DMFile::ColDataType::Elements));
        ASSERT_EQ(dmfile1->isColIndexExist(col_def.id), dmfile2->isColIndexExist(col_def.id));
        if (dmfile1->isColIndexExist(col_def.id))
        {
            ASSERT_EQ(dmfile1->colIndexSize(col_def.id), dmfile2->colIndexSize(col_def.id));
        }
        if (col_def.type->isNullable())
        {
            ASSERT_EQ(
                dmfile1->colDataSize(col_def.id, DMFile::ColDataType::NullMap),
                dmfile2->colDataSize(col_def.id, DMFile::ColDataType::NullMap));
        }
        if (col_def.type->getTypeId() == TypeIndex::Array)
        {
            ASSERT_EQ(
                dmfile1->colDataSize(col_def.id, DMFile::ColDataType::ArraySizes),
                dmfile2->colDataSize(col_def.id, DMFile::ColDataType::ArraySizes));
        }
    }
}

// test tiny data into v3, and read it
// check all data is in 0.merged and meta
TEST_F(DMFileMetaV2Test, CheckDMFileV3WithTinyData)
try
{
    auto cols = DMTestEnv::getDefaultColumns(DMTestEnv::PkType::HiddenTiDBRowID, /*add_nullable*/ true);

    const size_t num_rows_write = 128;

    DMFileBlockOutputStream::BlockProperty block_property1;
    block_property1.effective_num_rows = 1;
    block_property1.gc_hint_version = 1;
    block_property1.deleted_rows = 1;
    std::vector<DMFileBlockOutputStream::BlockProperty> block_propertys;
    block_propertys.push_back(block_property1);
    {
        // Prepare for write
        // Block 1: [0, 64)
        Block block1 = DMTestEnv::prepareSimpleWriteBlockWithNullable(0, num_rows_write);
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);
        stream->writePrefix();
        stream->write(block1, block_property1);
        stream->writeSuffix();

        ASSERT_EQ(dm_file->getPackProperties().property_size(), 1);
    }


    {
        // Test read
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write)),
            }));
    }

    {
        // Test file number
        auto dir = dm_file->path();

        std::vector<String> files;
        Poco::DirectoryIterator end;
        for (Poco::DirectoryIterator itr(dir); itr != end; ++itr)
        {
            if (itr.name() != "NGC" && itr.name() != "meta")
            {
                files.emplace_back(itr.name());
            }
        }
        ASSERT_EQ(files.size(), 1);
        ASSERT(files[0] == "0.merged");
    }

    /// Test restore the file from disk and read
    {
        dm_file = restoreDMFile();

        // Test dt property read success
        auto propertys = dm_file->getPackProperties();
        ASSERT_EQ(propertys.property_size(), 1);
        for (int i = 0; i < propertys.property_size(); i++)
        {
            const auto & property = propertys.property(i);
            ASSERT_EQ((size_t)property.num_rows(), (size_t)block_propertys[i].effective_num_rows);
            ASSERT_EQ((size_t)property.gc_hint_version(), (size_t)block_propertys[i].effective_num_rows);
            ASSERT_EQ((size_t)property.deleted_rows(), (size_t)block_propertys[i].deleted_rows);
        }
    }

    {
        // Test read after restore
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write)),
            }));
    }
}
CATCH

// test multiple data  into v3, and read it
TEST_F(DMFileMetaV2Test, CheckDMFileV3WithMultiData)
try
{
    auto cols = DMTestEnv::getDefaultColumns(DMTestEnv::PkType::HiddenTiDBRowID, /*add_nullable*/ true);

    const size_t num_rows_write = 128;

    DMFileBlockOutputStream::BlockProperty block_property1;
    block_property1.effective_num_rows = 1;
    block_property1.gc_hint_version = 1;
    block_property1.deleted_rows = 1;
    std::vector<DMFileBlockOutputStream::BlockProperty> block_propertys;
    block_propertys.push_back(block_property1);
    {
        Block block1 = DMTestEnv::prepareSimpleWriteBlockWithNullable(0, num_rows_write * 2000);
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);
        stream->writePrefix();
        stream->write(block1, block_property1);
        stream->writeSuffix();

        ASSERT_EQ(dm_file->getPackProperties().property_size(), 1);
    }

    {
        // Test read
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write * 2000)),
            }));
    }

    {
        // Test file number
        auto dir = dm_file->path();

        std::set<String> files;
        Poco::DirectoryIterator end;
        for (Poco::DirectoryIterator itr(dir); itr != end; ++itr)
        {
            if (itr.name() != "NGC" && itr.name() != "meta")
            {
                files.insert(itr.name());
            }
        }
        ASSERT_EQ(files.size(), 3); // handle, col data and merged file
        ASSERT(files.find("0.merged") != files.end());
        ASSERT(files.find("%2D1.dat") != files.end());
        ASSERT(files.find("1.dat") != files.end());
    }

    /// Test restore the file from disk and read
    {
        dm_file = restoreDMFile();

        // Test dt property read success
        auto propertys = dm_file->getPackProperties();
        ASSERT_EQ(propertys.property_size(), 1);
        for (int i = 0; i < propertys.property_size(); i++)
        {
            const auto & property = propertys.property(i);
            ASSERT_EQ((size_t)property.num_rows(), (size_t)block_propertys[i].effective_num_rows);
            ASSERT_EQ((size_t)property.gc_hint_version(), (size_t)block_propertys[i].effective_num_rows);
            ASSERT_EQ((size_t)property.deleted_rows(), (size_t)block_propertys[i].deleted_rows);
        }
    }

    {
        // Test read after restore
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write * 2000)),
            }));
    }
}
CATCH

TEST_F(DMFileMetaV2Test, MetaV2)
try
{
    auto check_pack_stats = [](const DMFilePtr & dmfile1, const DMFilePtr & dmfile2) {
        const auto & pack_stats1 = dmfile1->getPackStats();
        const auto & pack_stats2 = dmfile2->getPackStats();
        ASSERT_EQ(pack_stats1.size(), pack_stats2.size());
        for (size_t i = 0; i < pack_stats1.size(); ++i)
        {
            const auto & stat1 = pack_stats1[i];
            const auto & stat2 = pack_stats2[i];
            ASSERT_EQ(stat1.toDebugString(), stat2.toDebugString());
        }
    };

    auto check_pack_properties = [](const DMFilePtr & dmfile1, const DMFilePtr & dmfile2) {
        const auto & properties1 = dmfile1->getPackProperties();
        const auto & properties2 = dmfile2->getPackProperties();
        ASSERT_EQ(properties1.property_size(), properties2.property_size());
        for (int i = 0; i < properties1.property_size(); ++i)
        {
            const auto & p1 = properties1.property(i);
            const auto & p2 = properties2.property(i);
            ASSERT_EQ(p1.ShortDebugString(), p2.ShortDebugString());
        }
    };

    auto check_meta = [&](const DMFilePtr & dmfile1, const DMFilePtr & dmfile2) {
        ASSERT_FALSE(dmfile1->useMetaV2());
        ASSERT_TRUE(dmfile2->useMetaV2());
        check_pack_stats(dmfile1, dmfile2);
        check_pack_properties(dmfile1, dmfile2);
        checkColumnStats(dmfile1, dmfile2);
    };
    auto cols = DMTestEnv::getDefaultColumns(DMTestEnv::PkType::HiddenTiDBRowID, /*add_nullable*/ true);

    const size_t num_rows_write = 128;

    DMFileBlockOutputStream::BlockProperty block_property1;
    block_property1.effective_num_rows = 1;
    block_property1.gc_hint_version = 1;
    block_property1.deleted_rows = 1;
    DMFileBlockOutputStream::BlockProperty block_property2;
    block_property2.effective_num_rows = 2;
    block_property2.gc_hint_version = 2;
    block_property2.deleted_rows = 2;
    std::vector<DMFileBlockOutputStream::BlockProperty> block_propertys;
    block_propertys.push_back(block_property1);
    block_propertys.push_back(block_property2);
    DMFilePtr dmfile1, dmfile2;
    {
        Block block1 = DMTestEnv::prepareSimpleWriteBlockWithNullable(0, num_rows_write / 2);
        Block block2 = DMTestEnv::prepareSimpleWriteBlockWithNullable(num_rows_write / 2, num_rows_write);
        auto mode = DMFileMode::DirectoryChecksum;
        auto configuration = createConfiguration(mode);
        dmfile1 = DMFile::create(
            1,
            parent_path,
            std::move(configuration),
            128 * 1024,
            16 * 1024 * 1024,
            NullspaceID,
            DMFileFormat::V2);
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dmfile1, *cols);
        stream->writePrefix();
        stream->write(block1, block_property1);
        stream->write(block2, block_property2);
        stream->writeSuffix();
    }
    {
        Block block1 = DMTestEnv::prepareSimpleWriteBlockWithNullable(0, num_rows_write / 2);
        Block block2 = DMTestEnv::prepareSimpleWriteBlockWithNullable(num_rows_write / 2, num_rows_write);
        auto mode = DMFileMode::DirectoryMetaV2;
        auto configuration = createConfiguration(mode);
        dmfile2 = DMFile::create(
            2,
            parent_path,
            std::move(configuration),
            128 * 1024,
            16 * 1024 * 1024,
            NullspaceID,
            DMFileFormat::V3);
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dmfile2, *cols);
        stream->writePrefix();
        stream->write(block1, block_property1);
        stream->write(block2, block_property2);
        stream->writeSuffix();
    }

    LOG_DEBUG(Logger::get(), "check dmfile1 dmfile2");
    check_meta(dmfile1, dmfile2);

    // Restore MetaV2
    auto file_provider = dbContext().getFileProvider();
    auto dmfile3 = DMFile::restore(
        file_provider,
        dmfile2->fileId(),
        dmfile2->pageId(),
        dmfile2->parentPath(),
        DMFileMeta::ReadMode::all());
    LOG_DEBUG(Logger::get(), "check dmfile1 dmfile3");
    check_meta(dmfile1, dmfile3);

    {
        // Test read
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dmfile2, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        Block block;
        while ((block = stream->read())) {}
    }
}
CATCH

TEST_F(DMFileMetaV2Test, MetaV2Broken)
try
{
    auto cols = DMTestEnv::getDefaultColumns(DMTestEnv::PkType::HiddenTiDBRowID, /*add_nullable*/ true);

    const size_t num_rows_write = 128;

    DMFileBlockOutputStream::BlockProperty block_property1;
    block_property1.effective_num_rows = 1;
    block_property1.gc_hint_version = 1;
    block_property1.deleted_rows = 1;
    DMFileBlockOutputStream::BlockProperty block_property2;
    block_property2.effective_num_rows = 2;
    block_property2.gc_hint_version = 2;
    block_property2.deleted_rows = 2;
    std::vector<DMFileBlockOutputStream::BlockProperty> block_propertys;
    block_propertys.push_back(block_property1);
    block_propertys.push_back(block_property2);
    DMFilePtr dmfile;

    Block block1 = DMTestEnv::prepareSimpleWriteBlockWithNullable(0, num_rows_write / 2);
    Block block2 = DMTestEnv::prepareSimpleWriteBlockWithNullable(num_rows_write / 2, num_rows_write);
    auto mode = DMFileMode::DirectoryChecksum;
    auto configuration = createConfiguration(mode);
    dmfile = DMFile::create(
        1,
        parent_path,
        std::move(configuration),
        128 * 1024,
        16 * 1024 * 1024,
        NullspaceID,
        DMFileFormat::V3);
    auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dmfile, *cols);
    stream->writePrefix();
    stream->write(block1, block_property1);
    stream->write(block2, block_property2);
    stream->writeSuffix();

    breakFileMetaV2File(dmfile);

    try
    {
        auto file_provider = dbContext().getFileProvider();
        auto t = DMFile::restore(
            file_provider,
            dmfile->fileId(),
            dmfile->pageId(),
            dmfile->parentPath(),
            DMFileMeta::ReadMode::all());
        FAIL(); // Should not come here.
    }
    catch (const DB::Exception & e)
    {
        ASSERT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA) << e.message();
    }
}
CATCH

TEST_F(DMFileMetaV2Test, WriteReadWithArray)
try
{
    auto cols = DMTestEnv::getDefaultColumns(DMTestEnv::PkType::HiddenTiDBRowID, /*add_nullable*/ true);
    auto array_cd = ColumnDefine(100, "array", tests::typeFromString("Array(Float32)"));
    cols->emplace_back(array_cd);

    const size_t num_rows_write = 128;

    DMFileBlockOutputStream::BlockProperty block_property1{
        .not_clean_rows = 0,
        .deleted_rows = 1,
        .effective_num_rows = 1,
        .gc_hint_version = 1,
    };
    DMFileBlockOutputStream::BlockProperty block_property2{
        .not_clean_rows = 0,
        .deleted_rows = 2,
        .effective_num_rows = 2,
        .gc_hint_version = 2,
    };
    std::vector<DMFileBlockOutputStream::BlockProperty> block_propertys{block_property1, block_property2};

    Array vec1{Field(1.0), Field(2.0), Field(3.0)};
    Array vec2{Field(11.0), Field(12.0), Field(13.0)};
    {
        // Prepare for write
        // Block 1: [0, 64)
        Block block1 = DMTestEnv::prepareSimpleWriteBlockWithNullable(0, num_rows_write / 2);
        block1.insert(
            createVecFloat32Column<Array>(std::vector<Array>(num_rows_write / 2, vec1), array_cd.name, array_cd.id));
        // Block 2: [64, 128)
        Block block2 = DMTestEnv::prepareSimpleWriteBlockWithNullable(num_rows_write / 2, num_rows_write);
        block2.insert(
            createVecFloat32Column<Array>(std::vector<Array>(num_rows_write / 2, vec2), array_cd.name, array_cd.id));
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);
        stream->writePrefix();
        stream->write(block1, block_property1);
        stream->write(block2, block_property2);
        stream->writeSuffix();

        ASSERT_EQ(dm_file->getPackProperties().property_size(), 2);
    }

    std::vector<Array> expect_arr_values;
    for (size_t i = 0; i < num_rows_write; ++i)
    {
        if (i < num_rows_write / 2)
            expect_arr_values.emplace_back(vec1);
        else
            expect_arr_values.emplace_back(vec2);
    }
    {
        // Test read
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name, array_cd.name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write)),
                createVecFloat32Column<Array>(expect_arr_values),
            }));
    }

    /// Test restore the file from disk and read
    {
        dm_file = restoreDMFile();

        // Test dt property read success
        auto propertys = dm_file->getPackProperties();
        ASSERT_EQ(propertys.property_size(), 2);
        for (int i = 0; i < propertys.property_size(); i++)
        {
            const auto & property = propertys.property(i);
            ASSERT_EQ((size_t)property.num_rows(), (size_t)block_propertys[i].effective_num_rows);
            ASSERT_EQ((size_t)property.gc_hint_version(), (size_t)block_propertys[i].effective_num_rows);
            ASSERT_EQ((size_t)property.deleted_rows(), (size_t)block_propertys[i].deleted_rows);
        }
    }
    {
        // Test read after restore
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name, array_cd.name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write)),
                createVecFloat32Column<Array>(expect_arr_values),
            }));
    }
}
CATCH

TEST_F(DMFileMetaV2Test, SeekWithArray)
try
{
    auto cols = DMTestEnv::getDefaultColumns(DMTestEnv::PkType::HiddenTiDBRowID, /*add_nullable*/ true);
    auto array_cd = ColumnDefine(100, "array", tests::typeFromString("Array(Float32)"));
    cols->emplace_back(array_cd);

    const size_t num_rows_write = 8192;

    DMFileBlockOutputStream::BlockProperty block_property1{
        .not_clean_rows = 0,
        .deleted_rows = 1,
        .effective_num_rows = 1,
        .gc_hint_version = 1,
    };
    DMFileBlockOutputStream::BlockProperty block_property2{
        .not_clean_rows = 0,
        .deleted_rows = 2,
        .effective_num_rows = 2,
        .gc_hint_version = 2,
    };
    DMFileBlockOutputStream::BlockProperty block_property3{
        .not_clean_rows = 0,
        .deleted_rows = 3,
        .effective_num_rows = 3,
        .gc_hint_version = 3,
    };
    std::vector<DMFileBlockOutputStream::BlockProperty> block_propertys{
        block_property1,
        block_property2,
        block_property3,
    };

    Array vec1{Field(1.0), Field(2.0), Field(3.0)};
    Array vec2{Field(11.0), Field(12.0), Field(13.0), Field(14.0)};
    Array vec3{Field(111.0), Field(222.0), Field(333.0), Field(444.0), Field(555.0)};
    {
        // Prepare for write
        // Block 1: [0, 64)
        Block block1 = DMTestEnv::prepareSimpleWriteBlockWithNullable(0, num_rows_write / 3);
        block1.insert(
            createVecFloat32Column<Array>(std::vector<Array>(num_rows_write / 3, vec1), array_cd.name, array_cd.id));
        // Block 2: [64, 128)
        Block block2 = DMTestEnv::prepareSimpleWriteBlockWithNullable(num_rows_write / 3, num_rows_write * 2 / 3);
        block2.insert(
            createVecFloat32Column<Array>(std::vector<Array>(block2.rows(), vec2), array_cd.name, array_cd.id));
        // Block 3: [128, 192)
        Block block3 = DMTestEnv::prepareSimpleWriteBlockWithNullable(num_rows_write * 2 / 3, num_rows_write);
        block3.insert(
            createVecFloat32Column<Array>(std::vector<Array>(block3.rows(), vec3), array_cd.name, array_cd.id));
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);
        stream->writePrefix();
        stream->write(block1, block_property1);
        stream->write(block2, block_property2);
        stream->write(block3, block_property3);
        stream->writeSuffix();

        ASSERT_EQ(dm_file->getPackProperties().property_size(), 3);
    }

    dm_file = restoreDMFile();

    std::vector<Array> expect_arr_values;
    for (size_t i = 0; i < num_rows_write; ++i)
    {
        if (i < num_rows_write / 3)
            expect_arr_values.emplace_back(vec1);
        else if (i < num_rows_write * 2 / 3)
            expect_arr_values.emplace_back(vec2);
        else
            expect_arr_values.emplace_back(vec3);
    }
    {
        // Read all packs
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name, array_cd.name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write)),
                createVecFloat32Column<Array>(expect_arr_values),
            }));
    }
    {
        DMFileBlockInputStreamBuilder builder(dbContext());
        // Only read pack[0]
        auto read_ids = std::make_shared<IdSet>(IdSet{0});
        auto stream
            = builder.setColumnCache(column_cache)
                  .setReadPacks(read_ids)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        std::vector<Array> partial_expect_arr_values;
        partial_expect_arr_values.insert(
            partial_expect_arr_values.cend(),
            expect_arr_values.begin(),
            expect_arr_values.begin() + num_rows_write / 3);
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name, array_cd.name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write / 3)),
                createVecFloat32Column<Array>(partial_expect_arr_values),
            }));
    }
    {
        DMFileBlockInputStreamBuilder builder(dbContext());
        // Only read pack[1]
        auto read_ids = std::make_shared<IdSet>(IdSet{1});
        auto stream
            = builder.setColumnCache(column_cache)
                  .setReadPacks(read_ids)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        std::vector<Array> partial_expect_arr_values;
        partial_expect_arr_values.insert(
            partial_expect_arr_values.cend(),
            expect_arr_values.begin() + num_rows_write / 3,
            expect_arr_values.begin() + num_rows_write * 2 / 3);
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name, array_cd.name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(num_rows_write / 3, num_rows_write * 2 / 3)),
                createVecFloat32Column<Array>(partial_expect_arr_values),
            }));
    }
    {
        /// Test read
        DMFileBlockInputStreamBuilder builder(dbContext());
        // Only read pack[2]
        auto read_ids = std::make_shared<IdSet>(IdSet{2});
        auto stream
            = builder.setColumnCache(column_cache)
                  .setReadPacks(read_ids)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        std::vector<Array> partial_expect_arr_values;
        partial_expect_arr_values.insert(
            partial_expect_arr_values.cend(),
            expect_arr_values.begin() + num_rows_write * 2 / 3,
            expect_arr_values.end());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name, array_cd.name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(num_rows_write * 2 / 3, num_rows_write)),
                createVecFloat32Column<Array>(partial_expect_arr_values),
            }));
    }
    {
        /// Test read
        DMFileBlockInputStreamBuilder builder(dbContext());
        // Only read pack[0, 2]
        auto read_ids = std::make_shared<IdSet>(IdSet{0, 2});
        auto stream
            = builder.setColumnCache(column_cache)
                  .setReadPacks(read_ids)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        std::vector<Int64> partial_pk = createNumbers<Int64>(0, num_rows_write / 3);
        std::vector<Int64> pk_pack2 = createNumbers<Int64>(num_rows_write * 2 / 3, num_rows_write);
        partial_pk.insert(partial_pk.end(), pk_pack2.begin(), pk_pack2.end());
        std::vector<Array> partial_expect_arr_values;
        partial_expect_arr_values.insert(
            partial_expect_arr_values.cend(),
            expect_arr_values.begin(),
            expect_arr_values.begin() + num_rows_write / 3);
        partial_expect_arr_values.insert(
            partial_expect_arr_values.cend(),
            expect_arr_values.begin() + num_rows_write * 2 / 3,
            expect_arr_values.end());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name, array_cd.name}),
            createColumns({
                createColumn<Int64>(partial_pk),
                createVecFloat32Column<Array>(partial_expect_arr_values),
            }));
    }
    {
        /// Test read after skip
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        skipFirstPack(stream);
        std::vector<Array> partial_expect_arr_values;
        partial_expect_arr_values.insert(
            partial_expect_arr_values.cend(),
            expect_arr_values.begin() + num_rows_write / 3,
            expect_arr_values.end());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name, array_cd.name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(num_rows_write / 3, num_rows_write)),
                createVecFloat32Column<Array>(partial_expect_arr_values),
            }));
    }
}
CATCH

TEST_F(DMFileMetaV2Test, WriteReadNullableVectorColumn)
try
{
    auto log = Logger::get();
    // Verify that compression and checksum settings are configured correctly
    ASSERT_EQ(dbContext().getSettingsRef().dt_compression_method.get(), CompressionMethod::LZ4);
    ASSERT_EQ(dbContext().getSettingsRef().dt_checksum_algorithm.get(), ChecksumAlgo::XXH3);
    ASSERT_TRUE(dm_file->getConfiguration().has_value());
    ASSERT_EQ(dm_file->getConfiguration()->getChecksumAlgorithm(), ChecksumAlgo::XXH3);

    // Define columns: ID (Int64, not null) and embedding (Array(Float32), nullable)
    auto cols = std::make_shared<ColumnDefines>();

    // ID column (not null)
    ColumnDefine id_cd(1, "id", std::make_shared<DataTypeInt64>());
    cols->emplace_back(id_cd);

    // Embedding column (nullable vector with 1536 dimensions)
    ColumnDefine embedding_cd(
        2,
        "embedding",
        std::make_shared<DataTypeNullable>(std::make_shared<DataTypeArray>(std::make_shared<DataTypeFloat32>())));
    cols->emplace_back(embedding_cd);

    const size_t total_rows = 1000;
    const size_t filled_embedding_rows = 100;
    const size_t embedding_dimensions = 1536;

    // Prepare data in batches to avoid memory issues
    const size_t batch_size = 50;
    const size_t num_batches = total_rows / batch_size;

    {
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);
        stream->writePrefix();

        for (size_t batch = 0; batch < num_batches; ++batch)
        {
            size_t batch_start = batch * batch_size;
            size_t batch_end = (batch + 1) * batch_size;

            Block block;

            // Create ID column data (fully filled)
            std::vector<Int64> id_data;
            id_data.reserve(batch_size);
            for (size_t i = batch_start; i < batch_end; ++i)
            {
                id_data.push_back(static_cast<Int64>(i));
            }
            block.insert(DB::tests::createColumn<Int64>(id_data, id_cd.name, id_cd.id));

            // Create embedding column data (nullable, only first 100 rows filled)
            // Use a simpler approach similar to existing tests
            std::vector<std::optional<Array>> embedding_data;
            embedding_data.reserve(batch_size);

            for (size_t i = batch_start; i < batch_end; ++i)
            {
                if (i < filled_embedding_rows)
                {
                    // Create a 1536-dimension vector with values based on row index
                    Array vec;
                    vec.reserve(embedding_dimensions);
                    for (size_t dim = 0; dim < embedding_dimensions; ++dim)
                    {
                        // Use a simple pattern: row_id + dimension_index * 0.001
                        vec.push_back(static_cast<Float64>(i + dim * 0.001));
                    }
                    embedding_data.push_back(vec);
                }
                else
                {
                    // Null value for rows beyond the first 100
                    embedding_data.push_back(std::nullopt);
                }
            }

            // Create nullable array column using the tuple approach
            auto embedding_col = DB::tests::createColumn<Nullable<Array>>(
                std::make_tuple(std::make_shared<DataTypeFloat32>()),
                embedding_data);
            embedding_col.name = embedding_cd.name;
            embedding_col.column_id = embedding_cd.id;
            block.insert(embedding_col);

            stream->write(block, DMFileBlockOutputStream::BlockProperty{0, 0, 0, 0});
        }

        stream->writeSuffix();
    }

    // Read back and verify the data
    {
        DMFileBlockInputStreamBuilder builder(dbContext());
        builder.setRowsThreshold(100);
        LOG_INFO(log, "Begin to verify reading blocks from DMFile");
        auto stream = builder.build(
            dm_file,
            *cols,
            RowKeyRanges{RowKeyRange::newAll(false, 1)},
            std::make_shared<ScanContext>());

        size_t total_rows_read = 0;
        size_t non_null_embedding_count = 0;
        size_t null_embedding_count = 0;

        while (Block block = stream->read())
        {
            if (!block)
                break;

            ASSERT_EQ(block.columns(), 2);

            auto id_column = block.getByName("id").column;
            auto embedding_column = block.getByName("embedding").column;

            // Verify column types
            ASSERT_TRUE(id_column->isNumeric());
            ASSERT_TRUE(embedding_column->isColumnNullable());

            const auto * nullable_embedding = static_cast<const ColumnNullable *>(embedding_column.get());
            auto nested_column = nullable_embedding->getNestedColumnPtr();
            auto null_map = nullable_embedding->getNullMapColumnPtr();

            // Check if nested column is array type
            ASSERT_TRUE(typeid_cast<const ColumnArray *>(nested_column.get()) != nullptr);

            for (size_t i = 0; i < block.rows(); ++i)
            {
                // Verify ID values
                Int64 id_value = id_column->getInt(i);
                ASSERT_EQ(id_value, static_cast<Int64>(total_rows_read + i));

                // Verify embedding values
                bool is_null = null_map->getUInt(i) != 0;
                if (total_rows_read + i < filled_embedding_rows)
                {
                    // Should not be null for first 100 rows
                    ASSERT_FALSE(is_null) << "Row " << (total_rows_read + i) << " should not be null";

                    if (!is_null)
                    {
                        const auto * array_column = static_cast<const ColumnArray *>(nested_column.get());

                        // Verify array size (should be 1536 dimensions)
                        size_t array_size = array_column->sizeAt(non_null_embedding_count);
                        ASSERT_EQ(array_size, embedding_dimensions)
                            << "Row " << (total_rows_read + i) << " has wrong embedding dimension";

                        non_null_embedding_count++;
                    }
                }
                else
                {
                    // Should be null for rows beyond first 100
                    ASSERT_TRUE(is_null) << "Row " << (total_rows_read + i) << " should be null";
                    null_embedding_count++;
                }
            }

            total_rows_read += block.rows();
        }

        // Final verification for first DMFile
        ASSERT_EQ(total_rows_read, total_rows);
        ASSERT_EQ(non_null_embedding_count, filled_embedding_rows);
        ASSERT_EQ(null_embedding_count, total_rows - filled_embedding_rows);
    }
}
CATCH

TEST_F(DMFileMetaV2Test, WriteReadNullableEmptyArrayColumn)
try
{
    auto cols = std::make_shared<ColumnDefines>();
    ColumnDefine id_cd(1, "id", std::make_shared<DataTypeInt64>());
    ColumnDefine embedding_cd(
        2,
        "embedding",
        std::make_shared<DataTypeNullable>(std::make_shared<DataTypeArray>(std::make_shared<DataTypeFloat32>())));
    cols->emplace_back(id_cd);
    cols->emplace_back(embedding_cd);

    constexpr size_t total_rows = 128;

    {
        Block block;
        block.insert(DB::tests::createColumn<Int64>(createNumbers<Int64>(0, total_rows), id_cd.name, id_cd.id));

        std::vector<std::optional<Array>> embedding_data(total_rows, Array{});
        auto embedding_col = DB::tests::createColumn<Nullable<Array>>(
            std::make_tuple(std::make_shared<DataTypeFloat32>()),
            embedding_data);
        embedding_col.name = embedding_cd.name;
        embedding_col.column_id = embedding_cd.id;
        block.insert(embedding_col);

        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);
        stream->writePrefix();
        stream->write(block, DMFileBlockOutputStream::BlockProperty{0, 0, 0, 0});
        stream->writeSuffix();
    }

    const auto empty_elements_stream_name = IDataType::getFileNameForStream(
        DB::toString(embedding_cd.id),
        {IDataType::Substream::NullableElements, IDataType::Substream::ArrayElements});
    const auto empty_elements_fname = colDataFileName(empty_elements_stream_name);
    const auto empty_elements_path = dm_file->path() + "/" + empty_elements_fname;
    const auto * dmfile_meta = typeid_cast<const DMFileMetaV2 *>(dm_file->getMeta().get());
    ASSERT_TRUE(dmfile_meta != nullptr);
    ASSERT_EQ(dm_file->getColumnStat(embedding_cd.id).data_bytes, 0);
    ASSERT_FALSE(Poco::File(empty_elements_path).exists());
    auto info_iter = dmfile_meta->merged_sub_file_infos.find(empty_elements_fname);
    ASSERT_NE(info_iter, dmfile_meta->merged_sub_file_infos.end());
    ASSERT_EQ(info_iter->second.size, 0);

    dm_file = restoreDMFile();

    {
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream = builder.build(
            dm_file,
            *cols,
            RowKeyRanges{RowKeyRange::newAll(false, 1)},
            std::make_shared<ScanContext>());

        size_t rows_read = 0;
        while (Block block = stream->read())
        {
            if (!block)
                break;

            ASSERT_EQ(block.columns(), 2);

            auto id_column = block.getByName(id_cd.name).column;
            auto embedding_column = block.getByName(embedding_cd.name).column;
            const auto * nullable_embedding = typeid_cast<const ColumnNullable *>(embedding_column.get());
            ASSERT_TRUE(nullable_embedding != nullptr);

            const auto * array_column = typeid_cast<const ColumnArray *>(&nullable_embedding->getNestedColumn());
            ASSERT_TRUE(array_column != nullptr);

            auto null_map = nullable_embedding->getNullMapColumnPtr();
            for (size_t i = 0; i < block.rows(); ++i)
            {
                ASSERT_EQ(id_column->getInt(i), static_cast<Int64>(rows_read + i));
                ASSERT_EQ(null_map->getUInt(i), 0);
                ASSERT_EQ(array_column->sizeAt(i), 0);
            }
            rows_read += block.rows();
        }
        ASSERT_EQ(rows_read, total_rows);
    }
}
CATCH

class DMFileTest
    : public DMFileMetaV2Test
    , public testing::WithParamInterface<DMFileMode>
{
public:
    DMFileTest() = default;

    void SetUp() override
    {
        DB::DM::tests::DMFileMetaV2Test::SetUp();

        auto mode = GetParam();
        auto configuration = createConfiguration(mode);
        parent_path = TiFlashStorageTestBasic::getTemporaryPath();
        path_pool = std::make_shared<StoragePathPool>(db_context->getPathPool().withTable("test", "DMFileTest", false));
        storage_pool = std::make_shared<StoragePool>(*db_context, NullspaceID, /*ns_id*/ 100, *path_pool, "test.t1");
        dm_file = DMFile::create(
            1,
            parent_path,
            std::move(configuration),
            128 * 1024,
            16 * 1024 * 1024,
            NullspaceID,
            modeToVersion(mode));
        table_columns = std::make_shared<ColumnDefines>();
        column_cache = std::make_shared<ColumnCache>();

        DB::tests::TiFlashTestEnv::disableS3Config();

        reload();
    }
};

TEST_P(DMFileTest, WriteRead)
try
{
    auto cols = DMTestEnv::getDefaultColumns(DMTestEnv::PkType::HiddenTiDBRowID, /*add_nullable*/ true);

    const size_t num_rows_write = 128;

    DMFileBlockOutputStream::BlockProperty block_property1;
    block_property1.effective_num_rows = 1;
    block_property1.gc_hint_version = 1;
    block_property1.deleted_rows = 1;
    DMFileBlockOutputStream::BlockProperty block_property2;
    block_property2.effective_num_rows = 2;
    block_property2.gc_hint_version = 2;
    block_property2.deleted_rows = 2;
    std::vector<DMFileBlockOutputStream::BlockProperty> block_propertys;
    block_propertys.push_back(block_property1);
    block_propertys.push_back(block_property2);
    {
        // Prepare for write
        // Block 1: [0, 64)
        Block block1 = DMTestEnv::prepareSimpleWriteBlockWithNullable(0, num_rows_write / 2);
        // Block 2: [64, 128)
        Block block2 = DMTestEnv::prepareSimpleWriteBlockWithNullable(num_rows_write / 2, num_rows_write);
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);
        stream->writePrefix();
        stream->write(block1, block_property1);
        stream->write(block2, block_property2);
        stream->writeSuffix();

        ASSERT_EQ(dm_file->getPackProperties().property_size(), 2);
    }


    {
        // Test read
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write)),
            }));
    }

    /// Test restore the file from disk and read
    {
        dm_file = restoreDMFile();

        // Test dt property read success
        auto propertys = dm_file->getPackProperties();
        ASSERT_EQ(propertys.property_size(), 2);
        for (int i = 0; i < propertys.property_size(); i++)
        {
            const auto & property = propertys.property(i);
            ASSERT_EQ((size_t)property.num_rows(), (size_t)block_propertys[i].effective_num_rows);
            ASSERT_EQ((size_t)property.gc_hint_version(), (size_t)block_propertys[i].effective_num_rows);
            ASSERT_EQ((size_t)property.deleted_rows(), (size_t)block_propertys[i].deleted_rows);
        }
    }
    {
        // Test read after restore
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write)),
            }));
    }
}
CATCH

// test seek
TEST_P(DMFileTest, Seek)
try
{
    auto cols = DMTestEnv::getDefaultColumns(DMTestEnv::PkType::HiddenTiDBRowID, /*add_nullable*/ true);

    const size_t num_rows_write = 8192;

    DMFileBlockOutputStream::BlockProperty block_property1{
        .not_clean_rows = 0,
        .deleted_rows = 1,
        .effective_num_rows = 1,
        .gc_hint_version = 1,
    };
    DMFileBlockOutputStream::BlockProperty block_property2{
        .not_clean_rows = 0,
        .deleted_rows = 2,
        .effective_num_rows = 2,
        .gc_hint_version = 2,
    };
    DMFileBlockOutputStream::BlockProperty block_property3{
        .not_clean_rows = 0,
        .deleted_rows = 3,
        .effective_num_rows = 3,
        .gc_hint_version = 3,
    };
    std::vector<DMFileBlockOutputStream::BlockProperty> block_propertys;
    block_propertys.push_back(block_property1);
    block_propertys.push_back(block_property2);
    block_propertys.push_back(block_property3);
    {
        // Prepare for write
        // Block 1: [0, 64)
        Block block1 = DMTestEnv::prepareSimpleWriteBlockWithNullable(0, num_rows_write / 3);
        // Block 2: [64, 128)
        Block block2 = DMTestEnv::prepareSimpleWriteBlockWithNullable(num_rows_write / 3, num_rows_write * 2 / 3);
        // Block 3: [128, 192)
        Block block3 = DMTestEnv::prepareSimpleWriteBlockWithNullable(num_rows_write * 2 / 3, num_rows_write);
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);
        stream->writePrefix();
        stream->write(block1, block_property1);
        stream->write(block2, block_property2);
        stream->write(block3, block_property3);
        stream->writeSuffix();

        ASSERT_EQ(dm_file->getPackProperties().property_size(), 3);
    }
    {
        /// Test read all packs
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write)),
            }));
    }
    {
        DMFileBlockInputStreamBuilder builder(dbContext());
        // no pack are used, nothing to be skipped
        auto read_ids = std::make_shared<IdSet>(IdSet{});
        auto stream
            = builder.setColumnCache(column_cache)
                  .setReadPacks(read_ids)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        ASSERT_EQ(stream->skipNextBlock(), 0);
        // nothing to be read
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, 0)),
            }));
    }
    {
        /// Test read after skip
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        skipFirstPack(stream);
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(num_rows_write / 3, num_rows_write)),
            }));
    }
}
CATCH

TEST_P(DMFileTest, GetSkippedRows)
try
{
    auto cols = DMTestEnv::getDefaultColumns(DMTestEnv::PkType::HiddenTiDBRowID, /*add_nullable*/ true);

    const size_t num_rows_write = 1024;

    DMFileBlockOutputStream::BlockProperty block_property1{
        .not_clean_rows = 0,
        .deleted_rows = 1,
        .effective_num_rows = 1,
        .gc_hint_version = 1,
    };
    DMFileBlockOutputStream::BlockProperty block_property2{
        .not_clean_rows = 0,
        .deleted_rows = 2,
        .effective_num_rows = 2,
        .gc_hint_version = 2,
    };
    DMFileBlockOutputStream::BlockProperty block_property3{
        .not_clean_rows = 0,
        .deleted_rows = 3,
        .effective_num_rows = 3,
        .gc_hint_version = 3,
    };
    std::vector<DMFileBlockOutputStream::BlockProperty> block_propertys;
    block_propertys.push_back(block_property1);
    block_propertys.push_back(block_property2);
    block_propertys.push_back(block_property3);
    {
        // Prepare for write
        // Block 1: [0, 341)
        Block block1 = DMTestEnv::prepareSimpleWriteBlockWithNullable(0, num_rows_write / 3);
        // Block 2: [342, 682)
        Block block2 = DMTestEnv::prepareSimpleWriteBlockWithNullable(num_rows_write / 3, num_rows_write * 2 / 3);
        // Block 3: [683, 1024)
        Block block3 = DMTestEnv::prepareSimpleWriteBlockWithNullable(num_rows_write * 2 / 3, num_rows_write);
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);
        stream->writePrefix();
        stream->write(block1, block_property1);
        stream->write(block2, block_property2);
        stream->write(block3, block_property3);
        stream->writeSuffix();

        ASSERT_EQ(dm_file->getPackProperties().property_size(), 3);
    }
    {
        /// Test read all packs
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        // nothing is skipped
        size_t skip_rows;
        ASSERT_TRUE(stream->getSkippedRows(skip_rows));
        ASSERT_EQ(skip_rows, 0);
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write)),
            }));
    }
    {
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto read_ids = std::make_shared<IdSet>(IdSet{});
        auto stream
            = builder.setColumnCache(column_cache)
                  .setReadPacks(read_ids)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        // pack[0, 1, 2] are skipped
        size_t skip_rows;
        ASSERT_FALSE(stream->getSkippedRows(skip_rows));
        ASSERT_EQ(skip_rows, num_rows_write);
        // nothing to be read
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, 0)),
            }));
    }
    {
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto read_ids = std::make_shared<IdSet>(IdSet{2});
        auto stream
            = builder.setColumnCache(column_cache)
                  .setReadPacks(read_ids)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        // pack[0, 1] are skipped
        size_t skip_rows;
        ASSERT_TRUE(stream->getSkippedRows(skip_rows));
        ASSERT_EQ(skip_rows, num_rows_write * 2 / 3);
        // pack[2] is read
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(num_rows_write * 2 / 3, num_rows_write)),
            }));
    }
    {
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto read_ids = std::make_shared<IdSet>(IdSet{0, 2});
        auto stream
            = builder.setColumnCache(column_cache)
                  .setReadPacks(read_ids)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        // nothing is skipped
        size_t skip_rows;
        ASSERT_TRUE(stream->getSkippedRows(skip_rows));
        ASSERT_EQ(skip_rows, 0);
        // pack[0, 2] is read
        std::vector<Int64> expect_values = createNumbers<Int64>(0, num_rows_write / 3);
        std::vector<Int64> pack2_values = createNumbers<Int64>(num_rows_write * 2 / 3, num_rows_write);
        expect_values.insert(expect_values.end(), pack2_values.begin(), pack2_values.end());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(expect_values),
            }));
    }
}
CATCH

TEST_P(DMFileTest, GcFlag)
try
{
    // clean
    auto file_provider = dbContext().getFileProvider();
    auto id = dm_file->fileId();
    dm_file->remove(file_provider);
    dm_file.reset();

    auto mode = GetParam();
    auto configuration = createConfiguration(mode);

    dm_file = DMFile::create(
        id,
        parent_path,
        std::move(configuration),
        128 * 1024,
        16 * 1024 * 1024,
        NullspaceID,
        modeToVersion(mode));
    // Right after created, the fil is not abled to GC and it is ignored by `listAllInPath`
    EXPECT_FALSE(dm_file->canGC());
    DMFile::ListOptions options;
    options.only_list_can_gc = true;
    auto scan_ids = DMFile::listAllInPath(file_provider, parent_path, options);
    ASSERT_TRUE(scan_ids.empty());

    {
        // Write some data and finialize the file
        auto cols = DMTestEnv::getDefaultColumns();
        auto num_rows_write = 128UL;
        Block block1 = DMTestEnv::prepareSimpleWriteBlock(0, num_rows_write / 2, false);
        Block block2 = DMTestEnv::prepareSimpleWriteBlock(num_rows_write / 2, num_rows_write, false);
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);

        DMFileBlockOutputStream::BlockProperty block_property;
        stream->writePrefix();
        stream->write(block1, block_property);
        stream->write(block2, block_property);
        stream->writeSuffix();
    }

    // The file remains not able to GC
    ASSERT_FALSE(dm_file->canGC());
    options.only_list_can_gc = false;
    // Now the file can be scaned
    scan_ids = DMFile::listAllInPath(file_provider, parent_path, options);
    ASSERT_EQ(scan_ids.size(), 1UL);
    EXPECT_EQ(*scan_ids.begin(), id);
    options.only_list_can_gc = true;
    scan_ids = DMFile::listAllInPath(file_provider, parent_path, options);
    EXPECT_TRUE(scan_ids.empty());

    // After enable GC, the file can be scaned with `can_gc=true`
    dm_file->enableGC();
    ASSERT_TRUE(dm_file->canGC());
    options.only_list_can_gc = false;
    scan_ids = DMFile::listAllInPath(file_provider, parent_path, options);
    ASSERT_EQ(scan_ids.size(), 1UL);
    EXPECT_EQ(*scan_ids.begin(), id);
    options.only_list_can_gc = true;
    scan_ids = DMFile::listAllInPath(file_provider, parent_path, options);
    ASSERT_EQ(scan_ids.size(), 1UL);
    EXPECT_EQ(*scan_ids.begin(), id);
}
CATCH

/// DMFileTest.InterruptedDrop_0 and InterruptedDrop_1 test that if deleting file
/// is interrupted by accident, we can safely ignore those broken files.

TEST_P(DMFileTest, InterruptedDrop0)
try
{
    auto cols = DMTestEnv::getDefaultColumns();

    const size_t num_rows_write = 128;

    {
        // Prepare for write
        Block block1 = DMTestEnv::prepareSimpleWriteBlock(0, num_rows_write / 2, false);
        Block block2 = DMTestEnv::prepareSimpleWriteBlock(num_rows_write / 2, num_rows_write, false);
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);

        DMFileBlockOutputStream::BlockProperty block_property;
        stream->writePrefix();
        stream->write(block1, block_property);
        stream->write(block2, block_property);
        stream->writeSuffix();
    }


    {
        // Test read
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write)),
            }));
    }

    FailPointHelper::enableFailPoint(FailPoints::exception_before_dmfile_remove_encryption);
    auto file_provider = dbContext().getFileProvider();
    try
    {
        dm_file->remove(file_provider);
    }
    catch (DB::Exception & e)
    {
        if (e.code() != ErrorCodes::FAIL_POINT_ERROR)
            throw;
    }

    // The broken file is ignored
    DMFile::ListOptions options;
    options.only_list_can_gc = true;
    auto res = DMFile::listAllInPath(file_provider, parent_path, options);
    EXPECT_TRUE(res.empty());
}
CATCH

TEST_P(DMFileTest, InterruptedDrop1)
try
{
    auto cols = DMTestEnv::getDefaultColumns();

    const size_t num_rows_write = 128;

    {
        // Prepare for write
        Block block1 = DMTestEnv::prepareSimpleWriteBlock(0, num_rows_write / 2, false);
        Block block2 = DMTestEnv::prepareSimpleWriteBlock(num_rows_write / 2, num_rows_write, false);
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);

        DMFileBlockOutputStream::BlockProperty block_property;
        stream->writePrefix();
        stream->write(block1, block_property);
        stream->write(block2, block_property);
        stream->writeSuffix();
    }


    {
        // Test read
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write)),
            }));
    }

    FailPointHelper::enableFailPoint(FailPoints::exception_before_dmfile_remove_from_disk);
    auto file_provider = dbContext().getFileProvider();
    try
    {
        dm_file->remove(file_provider);
    }
    catch (DB::Exception & e)
    {
        if (e.code() != ErrorCodes::FAIL_POINT_ERROR)
            throw;
    }

    // The broken file is ignored
    DMFile::ListOptions options;
    options.only_list_can_gc = true;
    auto res = DMFile::listAllInPath(file_provider, parent_path, options);
    EXPECT_TRUE(res.empty());
}
CATCH

/// Test reading rows with some filters

TEST_P(DMFileTest, ReadFilteredByHandle)
try
{
    auto cols = DMTestEnv::getDefaultColumns();

    const Int64 num_rows_write = 1024;
    const Int64 nparts = 5;
    const Int64 span_per_part = num_rows_write / nparts;

    {
        // Prepare some packs in DMFile
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);
        stream->writePrefix();
        size_t pk_beg = 0;

        DMFileBlockOutputStream::BlockProperty block_property;
        for (size_t i = 0; i < nparts; ++i)
        {
            auto pk_end = (i == nparts - 1) ? num_rows_write : (pk_beg + num_rows_write / nparts);
            Block block = DMTestEnv::prepareSimpleWriteBlock(pk_beg, pk_end, false);
            stream->write(block, block_property);
            pk_beg += num_rows_write / nparts;
        }
        stream->writeSuffix();
    }

    HandleRanges ranges{
        HandleRange{0, span_per_part}, // only first part
        HandleRange{800, num_rows_write},
        HandleRange{256, 700}, //
        HandleRange::newNone(), // none
        HandleRange{0, num_rows_write}, // full range
        HandleRange::newAll(), // full range
    };
    auto test_read_range = [&](const HandleRange & range) {
        // Test read
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream = builder.setColumnCache(column_cache)
                          .build(
                              dm_file,
                              *cols,
                              RowKeyRanges{RowKeyRange::fromHandleRange(range)},
                              std::make_shared<ScanContext>()); // Filtered by read_range

        Int64 expect_first_pk = static_cast<int>(std::floor(std::max(0, range.start) / span_per_part)) * span_per_part;
        Int64 expect_last_pk = std::min(
            num_rows_write, //
            static_cast<int>(std::ceil(std::min(num_rows_write, range.end) / span_per_part)) * span_per_part
                + (range.end % span_per_part ? span_per_part : 0));
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(expect_first_pk, expect_last_pk)),
            }))
            << fmt::format("range: {}, first: {}, last: {}", range.toDebugString(), expect_first_pk, expect_last_pk);
    };

    for (const auto & range : ranges)
    {
        SCOPED_TRACE("Test reading with range:" + range.toDebugString());
        test_read_range(range);
    }

    // Restore file from disk and read again
    dm_file = restoreDMFile();
    for (const auto & range : ranges)
    {
        SCOPED_TRACE("Test reading with range:" + range.toDebugString() + " after restoring DTFile");
        test_read_range(range);
    }
}
CATCH

namespace
{
RSOperatorPtr toRSFilter(const ColumnDefine & cd, const HandleRange & range)
{
    Attr attr = {cd.name, cd.id, cd.type};
    auto left = createGreaterEqual(attr, Field(range.start));
    auto right = createLess(attr, Field(range.end));
    return createAnd({left, right});
}
} // namespace

TEST_P(DMFileTest, ReadFilteredByRoughSetFilter)
try
{
    auto cols = DMTestEnv::getDefaultColumns();
    // Prepare columns
    ColumnDefine i64_cd(2, "i64", typeFromString("Int64"));
    cols->push_back(i64_cd);

    reload(cols);

    const Int64 num_rows_write = 1024;
    const Int64 nparts = 5;
    const Int64 span_per_part = num_rows_write / nparts;

    {
        // Prepare some packs in DMFile
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);

        DMFileBlockOutputStream::BlockProperty block_property;
        stream->writePrefix();
        size_t pk_beg = 0;
        for (size_t i = 0; i < nparts; ++i)
        {
            size_t pk_end = (i == nparts - 1) ? num_rows_write : (pk_beg + num_rows_write / nparts);
            Block block = DMTestEnv::prepareSimpleWriteBlock(pk_beg, pk_end, false);
            block.insert(DB::tests::createColumn<Int64>(createNumbers<Int64>(pk_beg, pk_end), i64_cd.name, i64_cd.id));
            stream->write(block, block_property);
            pk_beg += num_rows_write / nparts;
        }
        stream->writeSuffix();
    }

    HandleRanges ranges{
        HandleRange{0, span_per_part}, // only first part
        HandleRange{800, num_rows_write},
        HandleRange{256, 700}, //
        HandleRange::newNone(), // none
        HandleRange{0, num_rows_write}, // full range
        HandleRange::newAll(), // full range
    };
    auto test_read_filter = [&](const HandleRange & range) {
        // Filtered by rough set filter
        auto filter = toRSFilter(i64_cd, range);
        const auto read_ranges = RowKeyRanges{RowKeyRange::newAll(false, 1)};
        auto pack_result = DMFilePackFilter::loadFrom(dmContext(), dm_file, false, read_ranges, filter, {});
        // Test read
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream = builder.setColumnCache(column_cache)
                          .setDMFilePackFilterResult(pack_result)
                          .build(dm_file, *cols, read_ranges, std::make_shared<ScanContext>());

        Int64 expect_first_pk = static_cast<int>(std::floor(std::max(0, range.start) / span_per_part)) * span_per_part;
        Int64 expect_last_pk = std::min(
            num_rows_write, //
            static_cast<int>(std::ceil(std::min(num_rows_write, range.end) / span_per_part)) * span_per_part
                + (range.end % span_per_part ? span_per_part : 0));
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(expect_first_pk, expect_last_pk)),
            }))
            << fmt::format("range: {}, first: {}, last: {}", range.toDebugString(), expect_first_pk, expect_last_pk);
    };

    for (const auto & range : ranges)
    {
        SCOPED_TRACE("Test reading with filter range:" + range.toDebugString());
        test_read_filter(range);
    }

    // Restore file from disk and read again
    dm_file = restoreDMFile();
    for (const auto & range : ranges)
    {
        SCOPED_TRACE("Test reading with filter range:" + range.toDebugString() + " after restoring DTFile");
        test_read_filter(range);
    }
}
CATCH

// Test rough filter with some unsupported operations
TEST_P(DMFileTest, ReadFilteredByRoughSetFilterWithUnsupportedOperation)
try
{
    auto cols = DMTestEnv::getDefaultColumns();
    // Prepare columns
    ColumnDefine i64_cd(2, "i64", typeFromString("Int64"));
    cols->push_back(i64_cd);

    reload(cols);

    const Int64 num_rows_write = 1024;
    const Int64 nparts = 5;
    const Int64 span_per_part = num_rows_write / nparts;

    {
        // Prepare some packs in DMFile
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);

        DMFileBlockOutputStream::BlockProperty block_property;
        stream->writePrefix();
        size_t pk_beg = 0;
        for (size_t i = 0; i < nparts; ++i)
        {
            size_t pk_end = (i == nparts - 1) ? num_rows_write : (pk_beg + num_rows_write / nparts);
            Block block = DMTestEnv::prepareSimpleWriteBlock(pk_beg, pk_end, false);
            block.insert(DB::tests::createColumn<Int64>(createNumbers<Int64>(pk_beg, pk_end), i64_cd.name, i64_cd.id));
            stream->write(block, block_property);
            pk_beg += num_rows_write / nparts;
        }
        stream->writeSuffix();
    }

    std::vector<std::pair<DM::RSOperatorPtr, size_t>> filters;
    DM::RSOperatorPtr one_part_filter = toRSFilter(i64_cd, HandleRange{0, span_per_part});
    // <filter, num_rows_should_read>
    filters.emplace_back(one_part_filter, span_per_part); // only first part
    // <filter, num_rows_should_read>
    // (first range) And (Unsuppported) -> should filter some chunks by range
    filters.emplace_back(createAnd({one_part_filter, createUnsupported("test")}), span_per_part);
    // <filter, num_rows_should_read>
    // (first range) Or (Unsupported) -> should NOT filter any chunk
    filters.emplace_back(createOr({one_part_filter, createUnsupported("test")}), num_rows_write);
    auto test_read_filter = [&](const DM::RSOperatorPtr & filter, const size_t num_rows_should_read) {
        const auto read_ranges = RowKeyRanges{RowKeyRange::newAll(false, 1)};
        auto pack_result = DMFilePackFilter::loadFrom(dmContext(), dm_file, false, read_ranges, filter, {});
        // Test read
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream = builder.setColumnCache(column_cache)
                          .setDMFilePackFilterResult(pack_result)
                          .build(dm_file, *cols, read_ranges, std::make_shared<ScanContext>());

        Int64 expect_first_pk = 0;
        Int64 expect_last_pk = num_rows_should_read;
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(expect_first_pk, expect_last_pk)),
            }))
            << fmt::format("first: {}, last: {}", expect_first_pk, expect_last_pk);
    };

    for (size_t i = 0; i < filters.size(); ++i)
    {
        const auto & filter = filters[i].first;
        const auto num_rows_should_read = filters[i].second;
        SCOPED_TRACE("Test reading with idx: " + DB::toString(i) + ", filter range:" + filter->toDebugString());
        test_read_filter(filter, num_rows_should_read);
    }

    // Restore file from disk and read again
    dm_file = restoreDMFile();
    for (size_t i = 0; i < filters.size(); ++i)
    {
        const auto & filter = filters[i].first;
        const auto num_rows_should_read = filters[i].second;
        SCOPED_TRACE(
            "Test reading with idx: " + DB::toString(i) + ", filter range:" + filter->toDebugString()
            + " after restoring DTFile");
        test_read_filter(filter, num_rows_should_read);
    }
}
CATCH

TEST_P(DMFileTest, ReadFilteredByPackIndices)
try
{
    auto cols = DMTestEnv::getDefaultColumns();

    const Int64 num_rows_write = 1024;
    const Int64 nparts = 5;
    const Int64 span_per_part = num_rows_write / nparts;

    {
        // Prepare some packs in DMFile
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);

        DMFileBlockOutputStream::BlockProperty block_property;
        stream->writePrefix();
        size_t pk_beg = 0;
        for (size_t i = 0; i < nparts; ++i)
        {
            auto pk_end = (i == nparts - 1) ? num_rows_write : (pk_beg + num_rows_write / nparts);
            Block block = DMTestEnv::prepareSimpleWriteBlock(pk_beg, pk_end, false);
            stream->write(block, block_property);
            pk_beg += num_rows_write / nparts;
        }
        stream->writeSuffix();
    }

    std::vector<IdSet> test_sets;
    test_sets.emplace_back(IdSet{0});
    test_sets.emplace_back(IdSet{nparts - 1});
    test_sets.emplace_back(IdSet{nparts - 2, nparts - 1});
    test_sets.emplace_back(IdSet{1, 2});
    test_sets.emplace_back(IdSet{}); // filter all packs
    auto test_with_case_index = [&](const size_t test_index) {
        IdSetPtr id_set_ptr = nullptr; // Keep for not filter test
        if (test_index < test_sets.size())
            id_set_ptr = std::make_shared<IdSet>(test_sets[test_index]);

        // Test read
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .setReadPacks(id_set_ptr) // filter by pack index
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());

        Int64 expect_first_pk = 0;
        Int64 expect_last_pk = 0;
        if (id_set_ptr && !id_set_ptr->empty())
        {
            expect_first_pk = *(id_set_ptr->begin()) * span_per_part;
            auto last_id = *(id_set_ptr->rbegin());
            expect_last_pk = (last_id == nparts - 1) ? num_rows_write : (last_id + 1) * span_per_part;
        }
        else if (!id_set_ptr)
        {
            // not filter if it is nullptr
            expect_last_pk = num_rows_write;
        }
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(expect_first_pk, expect_last_pk)),
            }))
            << fmt::format("test index: {}, first: {}, last: {}", test_index, expect_first_pk, expect_last_pk);
    };
    for (size_t test_index = 0; test_index <= test_sets.size(); test_index++)
    {
        SCOPED_TRACE("Test reading with index:" + DB::toString(test_index));
        test_with_case_index(test_index);
    }

    // Restore file from disk and read again
    dm_file = restoreDMFile();
    for (size_t test_index = 0; test_index <= test_sets.size(); test_index++)
    {
        SCOPED_TRACE("Test reading with index:" + DB::toString(test_index) + " after restoring DTFile");
        test_with_case_index(test_index);
    }
}
CATCH

/// Test reading different column types

TEST_P(DMFileTest, NumberTypes)
try
{
    auto cols = DMTestEnv::getDefaultColumns();
    // Prepare columns
    ColumnDefine i64_col(2, "i64", typeFromString("Int64"));
    ColumnDefine f64_col(3, "f64", typeFromString("Float64"));
    cols->push_back(i64_col);
    cols->push_back(f64_col);

    reload(cols);

    const size_t num_rows_write = 128;
    {
        // Prepare write
        Block block = DMTestEnv::prepareSimpleWriteBlock(0, num_rows_write, false);
        block.insert(DB::tests::createColumn<Int64>(createNumbers<Int64>(0, num_rows_write), i64_col.name, i64_col.id));
        block.insert(
            DB::tests::createColumn<Float64>(std::vector<Float64>(num_rows_write, 0.125), f64_col.name, f64_col.id));

        auto stream = std::make_unique<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);

        DMFileBlockOutputStream::BlockProperty block_property;
        stream->writePrefix();
        stream->write(block, block_property);
        stream->writeSuffix();
    }

    {
        // Test Read
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name, i64_col.name, f64_col.name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write)),
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write)),
                createColumn<Float64>(std::vector<Float64>(num_rows_write, 0.125)),
            }));
    }
}
CATCH

TEST_P(DMFileTest, StringType)
try
{
    auto cols = DMTestEnv::getDefaultColumns();
    // Prepare columns
    ColumnDefine fixed_str_col(2, "str", typeFromString(DataTypeString::getDefaultName()));
    cols->push_back(fixed_str_col);

    reload(cols);

    const size_t num_rows_write = 128;
    {
        // Prepare write
        Block block = DMTestEnv::prepareSimpleWriteBlock(0, num_rows_write, false);
        block.insert(ColumnWithTypeAndName{
            DB::tests::makeColumn<String>(fixed_str_col.type, Strings(num_rows_write, "hello")),
            fixed_str_col.type,
            fixed_str_col.name,
            fixed_str_col.id});

        auto stream = std::make_unique<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);

        DMFileBlockOutputStream::BlockProperty block_property;
        stream->writePrefix();
        stream->write(block, block_property);
        stream->writeSuffix();
    }

    {
        // Test Read
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name, fixed_str_col.name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write)),
                createColumn<String>(std::vector<String>(num_rows_write, "hello")),
            }));
    }
}
CATCH

namespace
{
// Only format tests need to retain decoded bitmaps for inspection.
std::optional<std::vector<std::optional<NGramBloomPayload>>> loadNGramPacks(
    const DMFilePtr & file,
    ColId col_id,
    UInt8 gram_size,
    const FileProviderPtr & provider,
    const RSResults * candidates = nullptr,
    UInt64 * bytes_read = nullptr)
{
    std::vector<std::optional<NGramBloomPayload>> packs(file->getPacks());
    const UInt8 * scratch = nullptr;
    const auto collect = [&](size_t index, const NGramBloomPayload & payload) {
        if (!scratch)
            scratch = payload.bytes.data();
        EXPECT_EQ(payload.bytes.data(), scratch);
        EXPECT_LE(payload.bytes.capacity(), NGramBloomFilter::Bytes);
        packs[index] = payload;
    };
    if (!file->readNGramBloomFilter(col_id, gram_size, provider, nullptr, collect, candidates, bytes_read))
        return std::nullopt;
    return packs;
}

std::unique_ptr<DMFileWriter> ngramWriter(
    const DMFilePtr & file,
    const ColumnDefines & columns,
    Context & context,
    const NGramBloomColumnSizes & indexed_columns)
{
    const auto & settings = context.getSettingsRef();
    return std::make_unique<DMFileWriter>(
        file,
        columns,
        context.getFileProvider(),
        context.getWriteLimiter(),
        DMFileWriter::Options{
            CompressionSettings(settings.dt_compression_method, settings.dt_compression_level),
            settings.min_compress_block_size,
            settings.max_compress_block_size,
            indexed_columns});
}

void writeNGramPack(auto & writer, const ColumnDefine & label, Int64 start, const Strings & values)
{
    auto block = DMTestEnv::prepareSimpleWriteBlock(start, start + values.size(), false);
    auto column = label.type->createColumn();
    for (const auto & value : values)
        column->insert(Field(value));
    block.insert(ColumnWithTypeAndName{std::move(column), label.type, label.name, label.id});
    writer.write(block, {});
}

Strings saturatedNGramPack()
{
    Strings values(8192);
    std::mt19937_64 random(11390);
    for (auto & value : values)
        for (size_t i = 0; i < 20; ++i) // 60 B per row keeps this below the input budget.
        {
            char bytes[4];
            size_t length = 0;
            UTF8::utf8Encode(bytes, length, 0x4e00 + random() % 8192);
            value.append(bytes, length);
        }
    return values;
}

} // namespace

TEST_F(DMFileMetaV2Test, NGramBloomChecksumFrames)
try
{
    auto cols = DMTestEnv::getDefaultColumns();
    const ColumnDefine label(2, "label", typeFromString("String"));
    cols->push_back(label);
    reload(cols);
    dm_file = DMFile::create(2, parent_path, std::nullopt, 128 * 1024, 16 * 1024 * 1024, NullspaceID, DMFileFormat::V3);
    auto writer = ngramWriter(dm_file, *cols, dbContext(), {{label.id, 3}});
    writer->finalize();
    auto empty = restoreDMFile();
    ASSERT_FALSE(empty->getConfiguration());
    EXPECT_FALSE(loadNGramPacks(empty, label.id, 3, dbContext().getFileProvider()));
    EXPECT_EQ(static_cast<const DMFileMetaV2 &>(*empty->getMeta()).merged_sub_file_infos.count("2.ngb"), 0);

    const DMChecksumConfig config({}, 32, ChecksumAlgo::CRC32);
    dm_file = DMFile::create(3, parent_path, config, 128 * 1024, 16 * 1024 * 1024, NullspaceID, DMFileFormat::V3);
    writer = ngramWriter(dm_file, *cols, dbContext(), {{label.id, 3}});
    writeNGramPack(*writer, label, 0, {"a needle spans multiple checksum frames"});
    writeNGramPack(*writer, label, 1, {"ordinary"});
    writer->finalize();
    auto restored = restoreDMFile();
    auto packs = loadNGramPacks(restored, label.id, 3, dbContext().getFileProvider());
    ASSERT_TRUE(packs);
    ASSERT_EQ(packs->size(), 2);
    ASSERT_TRUE((*packs)[0]);
    ASSERT_TRUE((*packs)[1]);
    ASSERT_GT((*packs)[0]->bytes.size(), config.getChecksumFrameLength());
    EXPECT_LT((*packs)[1]->params.logical_bytes, (*packs)[0]->params.logical_bytes);
    auto grams = NGramBloomFilter::compilePattern("%needle%", '\\', 3);
    EXPECT_TRUE((*packs)[0]->mayMatch(grams));
    EXPECT_FALSE((*packs)[1]->mayMatch(grams));
}
CATCH

TEST_F(DMFileMetaV2Test, NGramBloomBatchesSmallPacks)
try
{
    auto cols = DMTestEnv::getDefaultColumns();
    const ColumnDefine label(2, "label", typeFromString("String"));
    cols->push_back(label);
    reload(cols);
    constexpr size_t packs = 1024;
    auto writer = ngramWriter(dm_file, *cols, dbContext(), {{label.id, 3}});
    for (size_t i = 0; i < packs; ++i)
        writeNGramPack(*writer, label, i, {""});
    const auto before = ProfileEvents::get(ProfileEvents::WriteBufferFromFileDescriptorWrite);
    writer->finalize();
    // Include ordinary column finalization and metadata writes in the batching bound.
    EXPECT_LT(ProfileEvents::get(ProfileEvents::WriteBufferFromFileDescriptorWrite) - before, packs / 2);
    const auto restored = loadNGramPacks(restoreDMFile(), label.id, 3, dbContext().getFileProvider());
    ASSERT_TRUE(restored);
    ASSERT_EQ(restored->size(), packs);
    for (const auto & payload : *restored)
    {
        ASSERT_TRUE(payload);
        ASSERT_EQ(payload->bytes, (std::vector<UInt8>{0}));
    }
}
CATCH

TEST_P(DMFileTest, NGramBloomRoundTrip)
try
{
    auto cols = DMTestEnv::getDefaultColumns();
    const ColumnDefine label(2, "label", typeFromString("Nullable(String)"));
    cols->push_back(label);
    reload(cols);

    const auto provider = dbContext().getFileProvider();
    const auto & settings = dbContext().getSettingsRef();
    DMFileWriter writer(
        dm_file,
        *cols,
        provider,
        dbContext().getWriteLimiter(),
        DMFileWriter::Options{
            CompressionSettings(settings.dt_compression_method, settings.dt_compression_level),
            settings.min_compress_block_size,
            settings.max_compress_block_size,
            {{label.id, 3}}});
    const Strings values{"My-Network-Äbc", "unrelated", String(NGramBloomFilter::MaxValueBytes + 1, 'z')};
    for (size_t i = 0; i < values.size(); ++i)
    {
        auto block = DMTestEnv::prepareSimpleWriteBlock(2 * i, 2 * i + 2, false);
        auto column = label.type->createColumn();
        column->insert(Field(values[i]));
        column->insertDefault();
        block.insert(ColumnWithTypeAndName{std::move(column), label.type, label.name, label.id});
        writer.write(block, {});
    }
    writer.finalize();
    auto restored = restoreDMFile();
    ASSERT_FALSE(loadNGramPacks(restored, MutSup::extra_handle_id, 3, provider));
    auto packs = loadNGramPacks(restored, label.id, 3, provider);
    if (GetParam() != DMFileMode::DirectoryMetaV2)
    {
        ASSERT_FALSE(packs);
        return;
    }

    ASSERT_TRUE(packs);
    ASSERT_EQ(values.size(), packs->size());
    const auto grams = NGramBloomFilter::compilePattern("%network%", '\\', 3);
    ASSERT_FALSE(grams.empty());
    ASSERT_TRUE((*packs)[0]);
    ASSERT_TRUE((*packs)[1]);
    EXPECT_TRUE((*packs)[0]->mayMatch(grams));
    EXPECT_TRUE((*packs)[0]->mayMatch(NGramBloomFilter::compilePattern("%äbc%", '\\', 3)));
    EXPECT_FALSE((*packs)[1]->mayMatch(grams));
    EXPECT_FALSE((*packs)[2]); // Value exceeded the input budget.
}
CATCH

TEST_P(DMFileTest, NGramBloomSaturatedPacksOmitted)
try
{
    if (GetParam() != DMFileMode::DirectoryMetaV2)
        return;
    auto cols = DMTestEnv::getDefaultColumns();
    const ColumnDefine label(2, "label", typeFromString("Nullable(String)"));
    cols->push_back(label);
    reload(cols);
    auto writer = ngramWriter(dm_file, *cols, dbContext(), {{label.id, 3}});
    const auto values = saturatedNGramPack();
    writeNGramPack(*writer, label, 0, values);
    writeNGramPack(*writer, label, values.size(), values);
    writer->finalize();

    auto restored = restoreDMFile();
    const auto & meta = static_cast<const DMFileMetaV2 &>(*restored->getMeta());
    EXPECT_EQ(meta.merged_sub_file_infos.count(fmt::format("{}.ngb", label.id)), 0);
    const auto before = ProfileEvents::get(ProfileEvents::DMFileNGramBloomReadBytes);
    for (size_t i = 0; i < 3; ++i)
        EXPECT_FALSE(loadNGramPacks(restored, label.id, 3, dbContext().getFileProvider()));
    EXPECT_EQ(ProfileEvents::get(ProfileEvents::DMFileNGramBloomReadBytes), before);
}
CATCH

TEST_P(DMFileTest, NGramBloomMixedSaturation)
try
{
    if (GetParam() != DMFileMode::DirectoryMetaV2)
        return;
    auto cols = DMTestEnv::getDefaultColumns();
    const ColumnDefine label(2, "label", typeFromString("Nullable(String)"));
    cols->push_back(label);
    reload(cols);
    auto writer = ngramWriter(dm_file, *cols, dbContext(), {{label.id, 3}});
    writeNGramPack(*writer, label, 0, {"ordinary repeated label", "ordinary repeated label"});
    auto values = saturatedNGramPack();
    // This real match is after saturation, so the uncovered pack must be kept.
    values.back() = "needle introduced after saturation";
    writeNGramPack(*writer, label, 2, values);
    writeNGramPack(*writer, label, 2 + values.size(), {"needle tail", "needle tail"});
    // All-NULL packs have no possible LIKE match. Their valid empty Bloom must
    // remain distinguishable from the omitted payload of the saturated pack.
    auto block = DMTestEnv::prepareSimpleWriteBlock(4 + values.size(), 5 + values.size(), false);
    auto nulls = label.type->createColumn();
    nulls->insertDefault();
    block.insert(ColumnWithTypeAndName{std::move(nulls), label.type, label.name, label.id});
    writer->write(block, {});
    writer->finalize();

    auto restored = restoreDMFile();
    auto packs = loadNGramPacks(restored, label.id, 3, dbContext().getFileProvider());
    ASSERT_TRUE(packs);
    ASSERT_EQ(packs->size(), 4);
    ASSERT_TRUE((*packs)[0]);
    EXPECT_FALSE((*packs)[1]);
    ASSERT_TRUE((*packs)[2]);
    ASSERT_TRUE((*packs)[3]);
    EXPECT_EQ((*packs)[3]->bytes, (std::vector<UInt8>{0}));
    auto predicate = createLike(Attr{label.name, label.id, label.type}, Field(String("%needle%")), '\\');
    auto results = predicate->roughCheck(0, packs->size(), {});
    NGramPredicates groups;
    predicate->collectNGramPredicates(groups, {{label.id, 3}});
    ASSERT_EQ(groups.size(), 1);
    ASSERT_EQ(groups.front().predicates.size(), 1);
    const auto before_probes = ProfileEvents::get(ProfileEvents::DMFileNGramBloomPackProbes);
    NGramBloomProbe probe(groups.front(), label.type);
    ASSERT_TRUE(restored->readNGramBloomFilter(label.id, 3, dbContext().getFileProvider(), nullptr, std::ref(probe)));
    probe.apply(results);
    EXPECT_EQ(probe.misses.size(), 2);
    EXPECT_EQ(results, (RSResults{RSResult::NoneNull, RSResult::SomeNull, RSResult::SomeNull, RSResult::NoneNull}));
    EXPECT_EQ(ProfileEvents::get(ProfileEvents::DMFileNGramBloomPackProbes) - before_probes, 3);
}
CATCH

namespace
{
struct NGramFilterObservation
{
    std::vector<size_t> used_packs;
    UInt64 bytes, probes, misses, range_skips;

    bool operator==(const NGramFilterObservation &) const = default;
};

NGramFilterObservation observeNGramFilter(
    Context & context,
    const DMFilePtr & file,
    const RSOperatorPtr & predicate,
    UInt8 gram_size,
    const RowKeyRanges & ranges = {},
    const IdSetPtr & read_packs = {},
    ReadTag tag = ReadTag::Query,
    const ScanContextPtr & stats = std::make_shared<ScanContext>(),
    const ReadLimiterPtr & limiter = nullptr)
{
    NGramBloomColumnSizes indexed_columns;
    for (const auto & [id, _] : file->getColumnStats())
        indexed_columns.emplace(id, gram_size);
    NGramPredicates groups;
    predicate->collectNGramPredicates(groups, indexed_columns);
    const auto bytes = ProfileEvents::get(ProfileEvents::DMFileNGramBloomReadBytes);
    const auto probes = ProfileEvents::get(ProfileEvents::DMFileNGramBloomPackProbes);
    const auto misses = ProfileEvents::get(ProfileEvents::DMFileNGramBloomPackMisses);
    const auto skips = ProfileEvents::get(ProfileEvents::DMFileNGramBloomRangeSkips);
    const auto result = DMFilePackFilter::loadFrom(
        nullptr,
        context.getFileProvider(),
        limiter,
        stats,
        file,
        false,
        ranges,
        predicate,
        read_packs,
        "");
    result->refineWithNGramBloom(file, context.getFileProvider(), stats, tag, groups);
    std::vector<size_t> used_packs;
    const auto & decisions = result->getPackRes();
    for (size_t i = 0; i < decisions.size(); ++i)
        if (decisions[i].isUse())
            used_packs.push_back(i);
    NGramFilterObservation observation{
        std::move(used_packs),
        ProfileEvents::get(ProfileEvents::DMFileNGramBloomReadBytes) - bytes,
        ProfileEvents::get(ProfileEvents::DMFileNGramBloomPackProbes) - probes,
        ProfileEvents::get(ProfileEvents::DMFileNGramBloomPackMisses) - misses,
        ProfileEvents::get(ProfileEvents::DMFileNGramBloomRangeSkips) - skips};
    EXPECT_EQ(stats->ngram_read_bytes.load(), observation.bytes);
    EXPECT_EQ(stats->ngram_probes.load(), observation.probes);
    EXPECT_EQ(stats->ngram_skipped_packs.load(), observation.misses);
    EXPECT_EQ(stats->ngram_range_skips.load(), observation.range_skips);
    return observation;
}
} // namespace

TEST_F(DMFileMetaV2Test, NGramBloomStreamingProbe)
try
{
    auto cols = DMTestEnv::getDefaultColumns();
    const ColumnDefine label(2, "label", typeFromString("String"));
    cols->push_back(label);
    reload(cols);
    auto writer = ngramWriter(dm_file, *cols, dbContext(), {{label.id, 3}});
    std::mt19937_64 random(11390);
    String text(10000, 'a');
    for (auto & c : text)
        c = "0123456789abcdefghijklmnopqrstuvwxyz"[random() % 36];

    // Sixteen full bitmaps span two batches. The unselected one-byte bitmap
    // separates them from the two folded bitmaps in the last batch.
    auto selected = std::make_shared<IdSet>();
    for (size_t i = 0; i < 16; ++i)
    {
        writeNGramPack(*writer, label, i, {text});
        selected->insert(i);
    }
    writeNGramPack(*writer, label, 16, {""});
    writeNGramPack(*writer, label, 17, {text.substr(0, 5000) + "!alpha!"});
    writeNGramPack(*writer, label, 18, {"!alpha!bravo!"});
    selected->insert(17);
    selected->insert(18);
    writer->finalize();
    const auto file = restoreDMFile();
    const auto & meta = static_cast<const DMFileMetaV2 &>(*file->getMeta());
    const auto & info = meta.merged_sub_file_infos.at("2.ngb");
    const auto frame = file->getConfiguration()->getChecksumHeaderLength();
    const auto bytes = info.size - (frame + 1);
    const Attr attr{label.name, label.id, label.type};
    const auto filter
        = createAnd({createLike(attr, Field(String("%!alpha!%"))), createLike(attr, Field(String("%!bravo!%")))});

    // The local file requests its byte allowance immediately before each pread.
    struct CountReads : ReadLimiter
    {
        CountReads()
            : ReadLimiter([] { return Int64{0}; }, 1 << 20, LimiterType::FG_READ)
        {}
        void consumeBytes(Int64 size) override { reads.push_back(size); }
        std::vector<size_t> reads;
    };
    const auto check = [&](bool corrupted) {
        const auto limiter = std::make_shared<CountReads>();
        const auto stats = std::make_shared<ScanContext>();
        const auto result
            = observeNGramFilter(dbContext(), file, filter, 3, {}, selected, ReadTag::LMFilter, stats, limiter);
        const auto full = NGramBloomFilter::Bytes + frame;
        const auto header = 35 + frame;
        const auto directory = 19 * 13 + sizeof(UInt64) + frame;
        const auto folded = bytes - header - directory - 16 * full;
        EXPECT_EQ(limiter->reads, (std::vector<size_t>{header, directory, 15 * full, full, folded}));
        EXPECT_EQ(stats->ngram_candidate_packs.load(), 18);
        EXPECT_EQ(stats->ngram_covered_packs.load(), corrupted ? 0 : 18);
        if (corrupted)
        {
            const std::vector<size_t> all(selected->begin(), selected->end());
            EXPECT_EQ(result, (NGramFilterObservation{all, bytes, 0, 0, 0}));
        }
        else
        {
            // Only packs 17 and 18 reach the second LIKE.
            EXPECT_EQ(result, (NGramFilterObservation{{18}, bytes, 20, 17, 0}));
        }
    };
    check(false);

    // The last frame fails after earlier batches have already produced misses.
    const auto path = meta.mergedPath(info.number);
    const auto last = info.offset + info.size - 1;
    char byte = 0;
    ASSERT_EQ(PosixRandomAccessFile::create(path)->pread(&byte, 1, last), 1);
    byte ^= 1;
    PosixWritableFile dst(path, false, -1, 0666);
    ASSERT_EQ(dst.pwrite(&byte, 1, last), 1);
    check(true);
}
CATCH

TEST_F(DMFileMetaV2Test, NGramBloomMultiColumnCandidates)
try
{
    auto cols = DMTestEnv::getDefaultColumns();
    const ColumnDefine a(2, "label_a", typeFromString("String"));
    const ColumnDefine b(3, "label_b", typeFromString("String"));
    cols->push_back(a);
    cols->push_back(b);
    reload(cols);
    auto writer = ngramWriter(dm_file, *cols, dbContext(), {{a.id, 3}, {b.id, 3}});
    // A covers packs 0 and 1. B covers packs 1 and 2. Invalid UTF-8 excludes pack 3 from both.
    for (Int64 i = 0; i < 4; ++i)
    {
        auto block = DMTestEnv::prepareSimpleWriteBlock(i, i + 1, false);
        block.insert(createColumn<String>({i < 2 ? "ordinary" : "\xff"}, a.name, a.id));
        block.insert(createColumn<String>({i == 1 || i == 2 ? "ordinary" : "\xff"}, b.name, b.id));
        writer->write(block, {});
    }
    writer->finalize();
    auto file = restoreDMFile();
    const Attr aa{a.name, a.id, a.type};
    const Attr bb{b.name, b.id, b.type};
    const auto missing = createLike(aa, Field(String("%absent%")));
    const auto missing_b = createLike(bb, Field(String("%absent%")));
    const auto stats = std::make_shared<ScanContext>();
    const auto filter = createAnd({missing, missing_b});
    const auto result = observeNGramFilter(dbContext(), file, filter, 3, {}, {}, ReadTag::LMFilter, stats);
    EXPECT_EQ(result.used_packs, (std::vector<size_t>{3}));
    EXPECT_EQ(stats->ngram_candidate_packs.load(), 4);
    EXPECT_EQ(stats->ngram_skipped_packs.load(), 3);
}
CATCH

TEST_F(DMFileMetaV2Test, NGramBloomPackInputBudget)
try
{
    auto cols = DMTestEnv::getDefaultColumns();
    const ColumnDefine label(2, "label", typeFromString("Nullable(String)"));
    cols->push_back(label);
    reload(cols);
    auto writer = ngramWriter(dm_file, *cols, dbContext(), {{label.id, 3}});
    Strings values(512, String(1024, 'a'));
    writeNGramPack(*writer, label, 0, values); // Exactly 512 KiB.
    values.emplace_back("needle");
    writeNGramPack(*writer, label, 512, values);
    writeNGramPack(*writer, label, 512 + values.size(), {"ordinary"});
    writer->finalize();

    auto file = restoreDMFile();
    const auto packs = loadNGramPacks(file, label.id, 3, dbContext().getFileProvider());
    ASSERT_TRUE(packs);
    ASSERT_EQ(packs->size(), 3);
    EXPECT_TRUE((*packs)[0]);
    EXPECT_FALSE((*packs)[1]);
    EXPECT_TRUE((*packs)[2]);
    const auto like = createLike(Attr{label.name, label.id, label.type}, Field(String("%needle%")), '\\');
    EXPECT_EQ(observeNGramFilter(dbContext(), file, like, 3).used_packs, (std::vector<size_t>{1}));
}
CATCH

TEST_F(DMFileMetaV2Test, NGramBloomWriterSettingsSnapshot)
try
{
    auto cols = DMTestEnv::getDefaultColumns();
    const ColumnDefine label(2, "label", typeFromString("String"));
    cols->push_back(label);
    reload(cols);

    auto context = dbContext();
    auto & settings = context.getSettingsRef();
    EXPECT_EQ(settings.dt_ngram_bloom_max_pack_input_bytes.get(), 524288u);
    EXPECT_EQ(settings.dt_ngram_bloom_hash_count.get(), 7u);
    for (const auto * invalid : {"0", "8", "4294967299"})
        EXPECT_THROW(settings.set("dt_ngram_bloom_hash_count", String(invalid)), Exception);
    EXPECT_EQ(settings.dt_ngram_bloom_hash_count.get(), 7u);

    settings.set("dt_ngram_bloom_max_pack_input_bytes", String("2097152"));
    settings.set("dt_ngram_bloom_hash_count", String("3"));
    DMFileBlockOutputStream writer(context, dm_file, *cols, {{label.id, 3}});
    settings.dt_ngram_bloom_max_pack_input_bytes = 1;
    settings.dt_ngram_bloom_hash_count = 7;
    const String value(NGramBloomFilter::MaxValueBytes, 'x');
    writeNGramPack(writer, label, 0, {value, value}); // Two 1 MiB values exactly fit.
    writeNGramPack(writer, label, 2, {value + "needle"}); // Single value too large.
    writeNGramPack(writer, label, 3, {value, value, "needle"}); // Pack too large.
    writeNGramPack(writer, label, 6, {""});
    writer.writeSuffix();

    const auto file = restoreDMFile();
    const auto packs = loadNGramPacks(file, label.id, 3, context.getFileProvider());
    ASSERT_TRUE(packs);
    ASSERT_EQ(packs->size(), 4);
    ASSERT_TRUE((*packs)[0]);
    EXPECT_EQ((*packs)[0]->params.hash_count, 3u);
    EXPECT_FALSE((*packs)[1]);
    EXPECT_FALSE((*packs)[2]);
    ASSERT_TRUE((*packs)[3]);
    EXPECT_EQ((*packs)[3]->params.hash_count, 3u);
    const auto like = createLike(Attr{label.name, label.id, label.type}, Field(String("%needle%")), '\\');
    EXPECT_EQ(observeNGramFilter(context, file, like, 3).used_packs, (std::vector<size_t>{1, 2}));
}
CATCH

TEST_F(DMFileMetaV2Test, NGramBloomGramSizeAcrossRewrites)
try
{
    auto cols = DMTestEnv::getDefaultColumns();
    const ColumnDefine label(2, "label", typeFromString("String"));
    cols->push_back(label);
    reload(cols);

    const Attr attr{label.name, label.id, label.type};
    const auto short_like = createLike(attr, Field(String("%针线%")), '\\');
    const auto long_like = createLike(attr, Field(String("%针线中%")), '\\');
    const auto either = std::vector<size_t>{0, 1};
    const auto match = std::vector<size_t>{1};
    for (UInt8 file_gram_size : {2, 3})
    {
        SCOPED_TRACE(file_gram_size);
        dm_file = DMFile::create(
            file_gram_size,
            parent_path,
            DMChecksumConfig{},
            128 * 1024,
            16 * 1024 * 1024,
            NullspaceID,
            DMFileFormat::V3);
        auto writer = ngramWriter(dm_file, *cols, dbContext(), {{label.id, file_gram_size}});
        writeNGramPack(*writer, label, 0, {""});
        writeNGramPack(*writer, label, 1, {"针线中"});
        writer->finalize();
        const auto file = restoreDMFile();
        const auto observe = [&](const RSOperatorPtr & like, UInt8 schema_gram_size) {
            return observeNGramFilter(dbContext(), file, like, schema_gram_size);
        };

        const auto three = observe(short_like, 3);
        EXPECT_EQ(three, (NGramFilterObservation{either, 0, 0, 0, 0}));
        const auto two = observe(short_like, 2);
        EXPECT_EQ(two.used_packs, file_gram_size == 2 ? match : either);
        EXPECT_EQ(two.probes, file_gram_size == 2 ? 2U : 0U);
        // Reuse this LIKE object under both schema snapshots. Mixed files can
        // still contain a real match after SET with a different gram size.
        const auto same = observe(long_like, file_gram_size);
        EXPECT_EQ(same.used_packs, match);
        EXPECT_EQ(same.probes, 2U);
        const auto changed = observe(long_like, file_gram_size == 3 ? 2 : 3);
        EXPECT_EQ(changed.used_packs, either);
        EXPECT_EQ(changed.probes, 0U);
        EXPECT_EQ(changed.bytes, 35 + file->getConfiguration()->getChecksumHeaderLength());
    }
}
CATCH

TEST_F(DMFileMetaV2Test, NGramBloomCoverageAcrossWriterBudget)
try
{
    auto cols = DMTestEnv::getDefaultColumns();
    const ColumnDefine label(2, "label", typeFromString("String"));
    cols->push_back(label);
    reload(cols);
    auto writer = ngramWriter(dm_file, *cols, dbContext(), {{label.id, 3}});
    constexpr size_t large_packs = 1100;
    // Leave 8 KiB of headroom after 1023 full-sized pack payloads. Larger
    // packs must be skipped while a later 8 KiB payload can still fit exactly.
    std::mt19937_64 random(11390);
    const auto make_text = [&](size_t len) {
        String text(len, '\0');
        for (auto & c : text)
            c = "0123456789abcdefghijklmnopqrstuvwxyz"[random() % 36];
        return text;
    };
    const auto smaller = make_text(5000);
    writeNGramPack(*writer, label, 0, {smaller});
    for (size_t i = 1; i <= large_packs; ++i)
        writeNGramPack(*writer, label, i, {make_text(10000)});
    writeNGramPack(*writer, label, large_packs + 1, {smaller});
    writeNGramPack(*writer, label, large_packs + 2, {"needle"});
    writer->finalize();
    writer.reset();
    auto file = restoreDMFile();
    const auto provider = dbContext().getFileProvider();
    const auto packs = loadNGramPacks(file, label.id, 3, provider);
    ASSERT_TRUE(packs);
    ASSERT_EQ(packs->size(), large_packs + 3);
    ASSERT_TRUE(packs->front());
    ASSERT_EQ(packs->front()->bytes.size(), NGramBloomFilter::Bytes / 2);
    ASSERT_TRUE((*packs)[1]);
    ASSERT_EQ((*packs)[1]->bytes.size(), NGramBloomFilter::Bytes);
    const size_t covered
        = std::count_if(packs->begin(), packs->end(), [](const auto & p) { return static_cast<bool>(p); });
    constexpr size_t budget_bytes = 16 * 1024 * 1024;
    constexpr size_t first_over_budget = budget_bytes / NGramBloomFilter::Bytes;
    ASSERT_EQ(covered, first_over_budget + 1);
    EXPECT_TRUE((*packs)[first_over_budget - 1]);
    EXPECT_FALSE((*packs)[first_over_budget]);
    ASSERT_TRUE((*packs)[large_packs + 1]);
    EXPECT_EQ((*packs)[large_packs + 1]->bytes, packs->front()->bytes);

    // The new marker cannot fit either. Ordinary LIKE must retain its pack.
    EXPECT_FALSE(packs->back());
    RSResults selected(packs->size(), RSResult::None);
    selected[large_packs + 1] = RSResult::Some;
    UInt64 read_bytes = 0;
    const auto partial = loadNGramPacks(file, label.id, 3, provider, &selected, &read_bytes);
    ASSERT_TRUE(partial);
    EXPECT_FALSE((*partial)[0]);
    ASSERT_TRUE((*partial)[large_packs + 1]);
    EXPECT_TRUE(
        (*partial)[large_packs + 1]->mayMatch(NGramBloomFilter::compilePattern(smaller.substr(0, 10), '\\', 3)));
    EXPECT_LT(read_bytes, 128 * 1024);

    auto like = createLike(Attr{label.name, label.id, label.type}, Field(String("%needle%")));
    auto tail = std::make_shared<IdSet>(IdSet{large_packs + 1, large_packs + 2});
    const auto result = observeNGramFilter(dbContext(), file, like, 3, {}, tail);
    EXPECT_EQ(result.probes, 1);
    ASSERT_FALSE(result.used_packs.empty());
    EXPECT_EQ(result.used_packs.back(), large_packs + 2);
}
CATCH

TEST_P(DMFileTest, NGramBloomCandidateRange)
try
{
    if (GetParam() != DMFileMode::DirectoryMetaV2)
        return;
    auto cols = DMTestEnv::getDefaultColumns();
    const ColumnDefine label(2, "label", typeFromString("Nullable(String)"));
    cols->push_back(label);
    reload(cols);
    auto writer = ngramWriter(dm_file, *cols, dbContext(), {{label.id, 3}});
    for (Int64 i = 0; i < 49; ++i)
        writeNGramPack(*writer, label, i, {i == 48 ? "needle" : "ordinary"});
    writer->finalize();
    auto file = restoreDMFile();
    const auto & meta = static_cast<const DMFileMetaV2 &>(*file->getMeta());
    const auto file_bytes = meta.merged_sub_file_infos.at("2.ngb").size;
    const Attr attr{label.name, label.id, label.type};
    const Field pattern(String("%needle%"));
    auto like = createLike(attr, pattern);
    auto lower_like = createLike(attr, pattern, '\\', true);

    const auto six = std::make_shared<IdSet>(IdSet{0, 1, 2, 3, 4, 5});
    const auto seven = std::make_shared<IdSet>(IdSet{0, 1, 2, 3, 4, 5, 48});
    const RowKeyRanges one{RowKeyRange::fromHandleRange({5, 6})};
    EXPECT_EQ(observeNGramFilter(dbContext(), file, like, 3, one), (NGramFilterObservation{{5}, 0, 0, 0, 1}));
    const auto partial = observeNGramFilter(dbContext(), file, like, 3, {}, six);
    EXPECT_GT(partial.bytes, 0);
    EXPECT_LT(partial.bytes, file_bytes);
    EXPECT_EQ(partial, (NGramFilterObservation{{}, partial.bytes, 6, 6, 0}));
    const auto lower = observeNGramFilter(dbContext(), file, lower_like, 3, one);
    EXPECT_GT(lower.bytes, 0);
    EXPECT_LT(lower.bytes, partial.bytes);
    EXPECT_EQ(lower, (NGramFilterObservation{{}, lower.bytes, 1, 1, 0}));
    const auto with_match = observeNGramFilter(dbContext(), file, like, 3, {}, seven);
    EXPECT_GT(with_match.bytes, partial.bytes);
    EXPECT_LT(with_match.bytes, file_bytes);
    EXPECT_EQ(with_match, (NGramFilterObservation{{48}, with_match.bytes, 7, 6, 0}));
    EXPECT_EQ(
        observeNGramFilter(dbContext(), file, like, 3, {RowKeyRange::fromHandleRange({55, 56})}),
        (NGramFilterObservation{{}, 0, 0, 0, 0}));

    const auto handle_equals = createEqual(
        Attr{MutSup::extra_handle_column_name, MutSup::extra_handle_id, typeFromString("Int64")},
        Field(Int64{5}));
    // The min/max predicate is last in the AND but narrows the candidates before Bloom I/O.
    EXPECT_EQ(
        observeNGramFilter(dbContext(), file, createAnd({like, handle_equals}), 3),
        (NGramFilterObservation{{5}, 0, 0, 0, 1}));
    EXPECT_EQ(
        observeNGramFilter(dbContext(), file, like, 3, {}, seven, ReadTag::MVCC),
        (NGramFilterObservation{{0, 1, 2, 3, 4, 5, 48}, 0, 0, 0, 0}));
    EXPECT_EQ(
        observeNGramFilter(dbContext(), file, createOr({like, handle_equals}), 3, {}, six),
        (NGramFilterObservation{{0, 1, 2, 3, 4, 5}, 0, 0, 0, 0}));
}
CATCH

TEST_F(DMFileMetaV2Test, NGramBloomSingleCandidateCostByColumnSize)
try
{
    auto cols = DMTestEnv::getDefaultColumns();
    const ColumnDefine tiny(2, "tiny", typeFromString("String"));
    const ColumnDefine wide(3, "wide", typeFromString("String"));
    cols->push_back(tiny);
    cols->push_back(wide);
    reload(cols);
    auto writer = ngramWriter(dm_file, *cols, dbContext(), {{tiny.id, 3}, {wide.id, 3}});
    constexpr size_t packs = 16;
    std::mt19937_64 random(73969);
    for (size_t i = 0; i < packs; ++i)
    {
        auto block = DMTestEnv::prepareSimpleWriteBlock(i, i + 1, false);
        String text(8192, '\0');
        for (auto & c : text)
            c = "0123456789abcdef"[random() % 16];
        block.insert(createColumn<String>({"abc"}, tiny.name, tiny.id));
        block.insert(createColumn<String>({text}, wide.name, wide.id));
        writer->write(block, {});
    }
    writer->finalize();
    const auto file = restoreDMFile();
    const auto & config = *file->getConfiguration();
    constexpr size_t directory_size = packs * 13 + sizeof(UInt64);
    ASSERT_GE(config.getChecksumFrameLength(), directory_size);
    const size_t metadata_bytes = 35 + directory_size + 2 * config.getChecksumHeaderLength();
    const auto tiny_data = file->getColumnStat(tiny.id).data_bytes;
    ASSERT_GT(tiny_data, 0);
    ASSERT_LE(tiny_data, metadata_bytes * packs);
    ASSERT_GT(file->getColumnStat(wide.id).data_bytes, metadata_bytes * packs);
    const auto one = std::make_shared<IdSet>(IdSet{5});
    const Field missing(String("%xylophone-zigzag-quartz%"));
    const auto tiny_like = createLike(Attr{tiny.name, tiny.id, tiny.type}, missing);
    const auto wide_like = createLike(Attr{wide.name, wide.id, wide.type}, missing);
    const auto cheap_scan = std::make_shared<ScanContext>();
    EXPECT_EQ(
        observeNGramFilter(dbContext(), file, tiny_like, 3, {}, one, ReadTag::Query, cheap_scan),
        (NGramFilterObservation{{5}, 0, 0, 0, 1}));
    EXPECT_EQ(cheap_scan->ngram_candidate_packs.load(), 1);
    EXPECT_EQ(cheap_scan->ngram_covered_packs.load(), 0);

    const auto expensive_scan = std::make_shared<ScanContext>();
    const auto result = observeNGramFilter(dbContext(), file, wide_like, 3, {}, one, ReadTag::Query, expensive_scan);
    EXPECT_EQ(result, (NGramFilterObservation{{}, result.bytes, 1, 1, 0}));
    EXPECT_GT(result.bytes, metadata_bytes);
    EXPECT_LT(result.bytes, static_cast<const DMFileMetaV2 &>(*file->getMeta()).merged_sub_file_infos.at("3.ngb").size);
    EXPECT_EQ(expensive_scan->ngram_candidate_packs.load(), 1);
    EXPECT_EQ(expensive_scan->ngram_covered_packs.load(), 1);

    // Exercise the exact cost boundary using the same file and bitmap.
    auto & data_bytes = file->getMeta()->getColumnStats().at(wide.id).data_bytes;
    data_bytes = metadata_bytes * packs;
    EXPECT_EQ(observeNGramFilter(dbContext(), file, wide_like, 3, {}, one), (NGramFilterObservation{{5}, 0, 0, 0, 1}));
    ++data_bytes;
    EXPECT_EQ(observeNGramFilter(dbContext(), file, wide_like, 3, {}, one), result);
    data_bytes = 0; // An unknown column data size cannot justify bypassing the index.
    EXPECT_EQ(observeNGramFilter(dbContext(), file, wide_like, 3, {}, one), result);
}
CATCH

TEST_P(DMFileTest, NGramBloomConjunctionCandidates)
try
{
    if (GetParam() != DMFileMode::DirectoryMetaV2)
        return;
    auto cols = DMTestEnv::getDefaultColumns();
    const ColumnDefine common(2, "common_label", typeFromString("String"));
    const ColumnDefine rare(3, "rare_label", typeFromString("String"));
    cols->push_back(common);
    cols->push_back(rare);
    reload(cols);
    auto writer = ngramWriter(dm_file, *cols, dbContext(), {{common.id, 3}, {rare.id, 3}});
    for (Int64 i = 0; i < 16; ++i)
    {
        auto block = DMTestEnv::prepareSimpleWriteBlock(i, i + 1, false);
        block.insert(createColumn<String>({"common"}, common.name, common.id));
        block.insert(createColumn<String>({i == 15 ? "needle" : "ordinary"}, rare.name, rare.id));
        writer->write(block, {});
    }
    writer->finalize();
    auto file = restoreDMFile();
    const auto & meta = static_cast<const DMFileMetaV2 &>(*file->getMeta());
    const auto rare_bytes = meta.merged_sub_file_infos.at("3.ngb").size;
    const auto common_bytes = meta.merged_sub_file_infos.at("2.ngb").size;

    auto needle = createLike(Attr{rare.name, rare.id, rare.type}, Field(String("%needle%")));
    auto absent = createLike(Attr{rare.name, rare.id, rare.type}, Field(String("%missing%")));
    auto common_like = createLike(Attr{common.name, common.id, common.type}, Field(String("%common%")));
    EXPECT_EQ(
        observeNGramFilter(dbContext(), file, createAnd({needle, createAnd({common_like, createNot(absent)})}), 3),
        (NGramFilterObservation{{15}, rare_bytes, 16, 15, 1}));
    EXPECT_EQ(
        observeNGramFilter(dbContext(), file, createAnd({common_like, needle}), 3),
        (NGramFilterObservation{{15}, common_bytes + rare_bytes, 32, 15, 0}));
    // Only the one pack that passes the first predicate needs the second probe.
    EXPECT_EQ(
        observeNGramFilter(dbContext(), file, createAnd({needle, absent, common_like}), 3),
        (NGramFilterObservation{{}, rare_bytes, 17, 16, 0}));
}
CATCH

namespace
{
// These tiny fixture records fit in a single default XXH3 DMFile frame.
// Re-sign the outer frame after mutating a record to exercise the summary's
// own directory and entry integrity checks.
String ngramTestFrame(const String & data)
{
    ChecksumFrame<DB::Digest::XXH3> frame{};
    frame.bytes = data.size();
    DB::Digest::XXH3 digest;
    digest.update(data.data(), data.size());
    frame.checksum = digest.checksum();
    return String(reinterpret_cast<const char *>(&frame), sizeof(frame)) + data;
}
} // namespace

TEST_P(DMFileTest, NGramBloomPackParametersAndCorruption)
try
{
    if (GetParam() != DMFileMode::DirectoryMetaV2)
        return;
    auto cols = DMTestEnv::getDefaultColumns();
    const ColumnDefine label(2, "label", typeFromString(DataTypeString::getDefaultName()));
    cols->push_back(label);
    reload(cols);
    auto writer = ngramWriter(dm_file, *cols, dbContext(), {{label.id, 3}});
    writeNGramPack(*writer, label, 0, {"abc"});
    writeNGramPack(*writer, label, 1, {"xyz"});
    writeNGramPack(*writer, label, 2, {"abc", "abc"});
    writer->finalize();

    auto file = restoreDMFile();
    const auto provider = dbContext().getFileProvider();
    const auto & meta = static_cast<const DMFileMetaV2 &>(*file->getMeta());
    const auto & info = meta.merged_sub_file_infos.at("2.ngb");
    const auto path = meta.mergedPath(info.number);
    ASSERT_EQ(file->getConfiguration()->getChecksumAlgorithm(), ChecksumAlgo::XXH3);
    auto packs = loadNGramPacks(file, label.id, 3, provider);
    ASSERT_TRUE(packs);
    ASSERT_EQ(packs->size(), 3);
    ASSERT_TRUE((*packs)[0]);
    ASSERT_TRUE((*packs)[1]);
    ASSERT_TRUE((*packs)[2]);
    EXPECT_EQ((*packs)[0]->bytes, (*packs)[2]->bytes);
    EXPECT_NE((*packs)[0]->bytes, (*packs)[1]->bytes);
    // Two distinct one-gram payloads of equal length let us swap whole frames.
    const size_t encoded = (*packs)[0]->bytes.size();
    ASSERT_GT(encoded, 0);
    ASSERT_EQ(encoded, (*packs)[1]->bytes.size());

    constexpr size_t header_size = 35;
    constexpr size_t pack_record = sizeof(UInt32) + sizeof(UInt8) + sizeof(UInt64);
    constexpr size_t directory_size = 3 * pack_record + sizeof(UInt64);
    constexpr size_t frame_size = sizeof(ChecksumFrame<DB::Digest::XXH3>);
    const size_t metadata_bytes = header_size + directory_size + 2 * frame_size;
    const size_t payload_bytes = encoded + frame_size;
    ASSERT_EQ(info.size, metadata_bytes + 3 * payload_bytes);

    UInt64 bytes_read = 0;
    const RSResults wrong_size{RSResult::Some};
    EXPECT_FALSE(loadNGramPacks(file, label.id, 3, provider, &wrong_size, &bytes_read));
    EXPECT_EQ(bytes_read, 0);

    RSResults selected{RSResult::Some, RSResult::None, RSResult::None};
    auto partial = loadNGramPacks(file, label.id, 3, provider, &selected, &bytes_read);
    ASSERT_TRUE(partial);
    ASSERT_EQ(partial->size(), 3);
    EXPECT_TRUE((*partial)[0]);
    EXPECT_FALSE((*partial)[1]);
    EXPECT_FALSE((*partial)[2]);
    EXPECT_EQ(bytes_read, metadata_bytes + payload_bytes);

    String original(info.size, '\0');
    auto src = PosixRandomAccessFile::create(path);
    ASSERT_EQ(src->pread(original.data(), original.size(), info.offset), static_cast<ssize_t>(original.size()));
    PosixWritableFile dst(path, false, -1, 0666);
    const auto install = [&](String image) {
        ASSERT_EQ(image.size(), original.size());
        ASSERT_EQ(dst.pwrite(image.data(), image.size(), info.offset), static_cast<ssize_t>(image.size()));
    };
    const auto header = original.substr(frame_size, header_size);
    const auto directory = original.substr(frame_size + header_size + frame_size, directory_size);
    const auto payloads = original.substr(metadata_bytes);
    const auto reconstructed = [&](const String & hdr, String dir, bool sign_directory = true) {
        if (sign_directory)
        {
            SipHash hash;
            hash.update(hdr);
            hash.update(dir.data(), dir.size() - sizeof(UInt64));
            const auto checksum = toLittleEndian(hash.get64());
            memcpy(dir.data() + dir.size() - sizeof(checksum), &checksum, sizeof(checksum));
        }
        return ngramTestFrame(hdr) + ngramTestFrame(dir) + payloads;
    };
    ASSERT_EQ(reconstructed(header, directory), original);

    auto predicate = createLike(Attr{label.name, label.id, label.type}, Field(String("%xyz%")));
    auto both = std::make_shared<IdSet>(IdSet{0, 1});
    const auto verify_fallback = [&] {
        const auto result = observeNGramFilter(dbContext(), restoreDMFile(), predicate, 3, {}, both);
        EXPECT_EQ(result.used_packs, (std::vector<size_t>{0, 1}));
        EXPECT_EQ(result.probes, 0);
        EXPECT_EQ(result.misses, 0);
    };
    // Corruption in the directory record for an unselected pack disables the
    // entire column, even if all selected pack records and frames are intact.
    auto dir = directory;
    dir[2 * pack_record + sizeof(UInt32)] ^= 1;
    install(reconstructed(header, dir, false));
    verify_fallback();

    // Re-sign malformed metadata to exercise the independent shape and identity checks.
    dir = directory;
    dir[2 * pack_record] = 3; // Wrong row count in pack 2.
    install(reconstructed(header, dir));
    verify_fallback();
    dir = directory;
    dir[2 * pack_record + sizeof(UInt32)] = 0; // Uncovered marker with a nonzero digest.
    install(reconstructed(header, dir));
    verify_fallback();
    dir = directory;
    dir[2 * pack_record + sizeof(UInt32)] = static_cast<char>(0xff); // Unsupported size on unselected pack 2.
    install(reconstructed(header, dir));
    EXPECT_FALSE(loadNGramPacks(restoreDMFile(), label.id, 3, provider, &selected));
    auto hdr = header;
    EXPECT_EQ(static_cast<UInt8>(hdr[8]), 1);
    EXPECT_EQ(static_cast<UInt8>(hdr[9]), 0);
    for (const size_t offset : {8, 9, 10, 32, 33, 34})
    {
        SCOPED_TRACE(offset);
        hdr = header;
        hdr[offset] ^= 1; // Layout, flags, physical file ID, n, hash ID, normalization ID.
        install(reconstructed(hdr, directory));
        verify_fallback();
    }

    // A missing gram size must not be inferred from the query's trigram definition.
    hdr = header;
    hdr[32] = 0;
    install(reconstructed(hdr, directory));
    verify_fallback();

    constexpr size_t second_entry = pack_record + sizeof(UInt32);
    dir = directory;
    dir[second_entry] = 8; // B=2, k=0 is invalid.
    install(reconstructed(header, dir));
    verify_fallback();
    dir[second_entry] = 9; // Legal B=2, k=1 but the old entry digest still binds k=7.
    install(reconstructed(header, dir));
    verify_fallback();

    // Build a one-probe, one-byte bitmap from the actual gram in pack 1.
    // The other packs keep their writer-produced two-byte, seven-probe entry.
    // A reader that uses the file's first parameters for this entry can lose the true row.
    const auto xyz = NGramBloomFilter::compilePattern("%xyz%", '\\', 3);
    ASSERT_EQ(xyz.size(), 1);
    const auto bit = static_cast<UInt8>(1u << (xyz.front() & 7));
    const String raw(1, static_cast<char>(bit));
    const UInt8 descriptor = 1; // (log2(1) << 3) | 1
    dir[second_entry] = descriptor;
    SipHash payload_hash;
    payload_hash.update(descriptor);
    payload_hash.update(raw);
    const auto digest = toLittleEndian(payload_hash.get64());
    memcpy(dir.data() + second_entry + sizeof(UInt8), &digest, sizeof(digest));
    auto image = reconstructed(header, dir).substr(0, metadata_bytes) + payloads.substr(0, payload_bytes)
        + ngramTestFrame(raw) + payloads.substr(2 * payload_bytes);
    auto adjusted_file = restoreDMFile();
    auto & adjusted_meta = static_cast<DMFileMetaV2 &>(*adjusted_file->getMeta());
    adjusted_meta.merged_sub_file_infos.at("2.ngb").size = image.size();
    // The next merged subfile retains its original offset; its contents stay intact.
    ASSERT_LT(image.size(), original.size());
    image.resize(original.size(), '\0');
    install(image);
    const auto adjusted = loadNGramPacks(adjusted_file, label.id, 3, provider);
    ASSERT_TRUE(adjusted);
    ASSERT_TRUE((*adjusted)[0]);
    ASSERT_TRUE((*adjusted)[1]);
    EXPECT_EQ((*adjusted)[0]->params.logical_bytes, 2);
    EXPECT_EQ((*adjusted)[0]->params.hash_count, 7);
    EXPECT_EQ((*adjusted)[1]->params.logical_bytes, 1);
    EXPECT_EQ((*adjusted)[1]->params.hash_count, 1);
    EXPECT_TRUE((*adjusted)[1]->mayMatch(xyz));
    EXPECT_FALSE((*adjusted)[1]->mayMatch({xyz.front() ^ 1}));
    EXPECT_EQ(
        observeNGramFilter(dbContext(), adjusted_file, predicate, 3, {}, both).used_packs,
        (std::vector<size_t>{1}));

    // Even a request for the first pack must verify the computed
    // end of the last entry against the subfile's declared physical extent.
    install(original);
    auto truncated = restoreDMFile();
    auto & truncated_meta = static_cast<DMFileMetaV2 &>(*truncated->getMeta());
    --truncated_meta.merged_sub_file_infos.at("2.ngb").size;
    bytes_read = 0;
    EXPECT_FALSE(loadNGramPacks(truncated, label.id, 3, provider, &selected, &bytes_read));
    EXPECT_EQ(bytes_read, metadata_bytes);

    auto oversized = restoreDMFile();
    auto & oversized_meta = static_cast<DMFileMetaV2 &>(*oversized->getMeta());
    oversized_meta.merged_sub_file_infos.at("2.ngb").size = 32 * 1024 * 1024 + 1;
    bytes_read = 0;
    EXPECT_FALSE(loadNGramPacks(oversized, label.id, 3, provider, &selected, &bytes_read));
    EXPECT_EQ(bytes_read, 0);

    // Each payload carries a complete valid DMFile frame, but the directory
    // binds the checksum to its pack. A swapped pair cannot prune.
    install(
        original.substr(0, metadata_bytes) + payloads.substr(payload_bytes, payload_bytes)
        + payloads.substr(0, payload_bytes) + payloads.substr(2 * payload_bytes));
    verify_fallback();

    // Corrupt only the middle payload. Disjoint candidates can still prune
    // both outer packs and account exactly for the two requested frames.
    auto damaged = original;
    damaged[metadata_bytes + 2 * payload_bytes - 1] ^= 1;
    install(damaged);
    auto outer = std::make_shared<IdSet>(IdSet{0, 2});
    EXPECT_EQ(
        observeNGramFilter(dbContext(), restoreDMFile(), predicate, 3, {}, outer),
        (NGramFilterObservation{{}, metadata_bytes + 2 * payload_bytes, 2, 2, 0}));
    verify_fallback();

    DMFileBlockInputStreamBuilder builder(dbContext());
    auto stream
        = builder.build(restoreDMFile(), *cols, {RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
    ASSERT_INPUTSTREAM_COLS_UR(
        stream,
        Strings({label.name}),
        createColumns({createColumn<String>({"abc", "xyz", "abc", "abc"})}));
}
CATCH

TEST_P(DMFileTest, NullableType)
try
{
    auto cols = DMTestEnv::getDefaultColumns();
    ColumnDefine nullable_col(2, "i32_null", typeFromString("Nullable(Int32)"));
    // Prepare columns
    cols->emplace_back(nullable_col);

    reload(cols);

    const size_t num_rows_write = 128;
    {
        // Prepare write
        Block block = DMTestEnv::prepareSimpleWriteBlock(0, num_rows_write, false);
        // Half of the column are filled by NULL
        auto col = nullable_col.type->createColumn();
        for (size_t i = 0; i < num_rows_write / 2; i++)
            col->insert(toField(static_cast<Int64>(i)));
        for (size_t i = 64; i < num_rows_write; i++)
            col->insertDefault();
        block.insert(ColumnWithTypeAndName{std::move(col), nullable_col.type, nullable_col.name, nullable_col.id});

        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);

        DMFileBlockOutputStream::BlockProperty block_property;
        stream->writePrefix();
        stream->write(block, block_property);
        stream->writeSuffix();
    }

    {
        // Test read
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream
            = builder.setColumnCache(column_cache)
                  .build(dm_file, *cols, RowKeyRanges{RowKeyRange::newAll(false, 1)}, std::make_shared<ScanContext>());
        std::vector<Int64> nullable_coldata = createNumbers<Int64>(0, num_rows_write / 2);
        nullable_coldata.resize(num_rows_write);
        std::vector<Int32> null_map(num_rows_write, 0);
        std::fill(null_map.begin() + num_rows_write / 2, null_map.end(), 1);
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name, nullable_col.name}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write)),
                createNullableColumn<Int32>(nullable_coldata, null_map),
            }));
    }
}
CATCH

INSTANTIATE_TEST_CASE_P(
    DTFileMode, //
    DMFileTest,
    testing::Values(DMFileMode::DirectoryLegacy, DMFileMode::DirectoryChecksum, DMFileMode::DirectoryMetaV2),
    paramToString);


/// DMFile test for clustered index
class DMFileClusteredIndexTest
    : public DB::base::TiFlashStorageTestBasic
    , public testing::WithParamInterface<DMFileMode>
{
public:
    DMFileClusteredIndexTest()
        : dm_file(nullptr)
    {}

    void SetUp() override
    {
        TiFlashStorageTestBasic::SetUp();
        path = TiFlashStorageTestBasic::getTemporaryPath();

        auto mode = GetParam();
        auto configuration = createConfiguration(mode);

        path_pool = std::make_shared<StoragePathPool>(db_context->getPathPool().withTable("test", "t", false));
        storage_pool = std::make_shared<StoragePool>(*db_context, NullspaceID, table_id, *path_pool, "test.t1");
        dm_file = DMFile::create(
            0,
            path,
            std::move(configuration),
            128 * 1024,
            16 * 1024 * 1024,
            NullspaceID,
            modeToVersion(mode));
        table_columns = std::make_shared<ColumnDefines>();
        column_cache = std::make_shared<ColumnCache>();

        reload();
    }

    // Update dm_context.
    void reload(ColumnDefinesPtr cols = {})
    {
        TiFlashStorageTestBasic::reload();
        if (!cols)
            cols = DMTestEnv::getDefaultColumns(
                is_common_handle ? DMTestEnv::PkType::CommonHandle : DMTestEnv::PkType::HiddenTiDBRowID);

        *table_columns = *cols;

        dm_context = DMContext::createUnique(
            *db_context,
            path_pool,
            storage_pool,
            /*min_version_*/ 0,
            NullspaceID,
            /*physical_table_id*/ 100,
            /*pk_col_id*/ 0,
            is_common_handle,
            rowkey_column_size,
            db_context->getSettingsRef());
    }


    DMContext & dmContext() { return *dm_context; }

    Context & dbContext() { return *db_context; }

private:
    String path;
    std::unique_ptr<DMContext> dm_context;
    /// all these var live as ref in dm_context
    std::shared_ptr<StoragePathPool> path_pool;
    std::shared_ptr<StoragePool> storage_pool;
    ColumnDefinesPtr table_columns;
    DeltaMergeStore::Settings settings;

protected:
    DMFilePtr dm_file;
    ColumnCachePtr column_cache;
    TableID table_id = 1;
    bool is_common_handle = true;
    size_t rowkey_column_size = 2;
};

TEST_P(DMFileClusteredIndexTest, WriteRead)
try
{
    auto cols = DMTestEnv::getDefaultColumns(
        is_common_handle ? DMTestEnv::PkType::CommonHandle : DMTestEnv::PkType::HiddenTiDBRowID);

    const size_t num_rows_write = 128;

    {
        // Prepare for write
        Block block1 = DMTestEnv::prepareSimpleWriteBlock(
            0,
            num_rows_write / 2,
            false,
            2,
            MutSup::extra_handle_column_name,
            MutSup::extra_handle_id,
            MutSup::getExtraHandleColumnStringType(),
            is_common_handle,
            rowkey_column_size);
        Block block2 = DMTestEnv::prepareSimpleWriteBlock(
            num_rows_write / 2,
            num_rows_write,
            false,
            2,
            MutSup::extra_handle_column_name,
            MutSup::extra_handle_id,
            MutSup::getExtraHandleColumnStringType(),
            is_common_handle,
            rowkey_column_size);
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);

        DMFileBlockOutputStream::BlockProperty block_property;
        stream->writePrefix();
        stream->write(block1, block_property);
        stream->write(block2, block_property);
        stream->writeSuffix();
    }


    {
        // Test read
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream = builder.setColumnCache(column_cache)
                          .build(
                              dm_file,
                              *cols,
                              RowKeyRanges{RowKeyRange::newAll(is_common_handle, rowkey_column_size)},
                              std::make_shared<ScanContext>());
        // mock common handle
        auto common_handle_coldata = [this]() {
            std::vector<Int64> int_coldata = createNumbers<Int64>(0, num_rows_write);
            Strings res;
            std::transform(int_coldata.begin(), int_coldata.end(), std::back_inserter(res), [this](Int64 v) {
                return genMockCommonHandle(v, rowkey_column_size);
            });
            return res;
        }();
        ASSERT_EQ(common_handle_coldata.size(), num_rows_write);
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<String>(common_handle_coldata),
            }));
    }
}
CATCH

TEST_P(DMFileClusteredIndexTest, ReadFilteredByHandle)
try
{
    auto cols = DMTestEnv::getDefaultColumns(
        is_common_handle ? DMTestEnv::PkType::CommonHandle : DMTestEnv::PkType::HiddenTiDBRowID);

    const Int64 num_rows_write = 1024;
    const Int64 nparts = 5;
    const Int64 span_per_part = num_rows_write / nparts;

    {
        // Prepare some packs in DMFile
        auto stream = std::make_shared<DMFileBlockOutputStream>(dbContext(), dm_file, *cols);

        DMFileBlockOutputStream::BlockProperty block_property;
        stream->writePrefix();
        size_t pk_beg = 0;
        for (size_t i = 0; i < nparts; ++i)
        {
            auto pk_end = (i == nparts - 1) ? num_rows_write : (pk_beg + num_rows_write / nparts);
            Block block = DMTestEnv::prepareSimpleWriteBlock(
                pk_beg,
                pk_end,
                false,
                2,
                MutSup::extra_handle_column_name,
                MutSup::extra_handle_id,
                MutSup::getExtraHandleColumnStringType(),
                is_common_handle,
                rowkey_column_size);
            stream->write(block, block_property);
            pk_beg += num_rows_write / nparts;
        }
        stream->writeSuffix();
    }

    struct QueryRangeInfo
    {
        QueryRangeInfo(const RowKeyRange & range_, Int64 start_, Int64 end_)
            : range(range_)
            , start(start_)
            , end(end_)
        {}
        RowKeyRange range;
        Int64 start, end;
    };
    std::vector<QueryRangeInfo> ranges{
        QueryRangeInfo{
            DMTestEnv::getRowKeyRangeForClusteredIndex(0, span_per_part, rowkey_column_size),
            0,
            span_per_part // only first part
        },
        QueryRangeInfo{
            DMTestEnv::getRowKeyRangeForClusteredIndex(800, num_rows_write, rowkey_column_size),
            800,
            num_rows_write},
        QueryRangeInfo{DMTestEnv::getRowKeyRangeForClusteredIndex(256, 700, rowkey_column_size), 256, 700},
        QueryRangeInfo{DMTestEnv::getRowKeyRangeForClusteredIndex(0, 0, rowkey_column_size), 0, 0}, //none
        QueryRangeInfo{
            DMTestEnv::getRowKeyRangeForClusteredIndex(0, num_rows_write, rowkey_column_size),
            0,
            num_rows_write,
        }, // full range
        QueryRangeInfo{
            DMTestEnv::getRowKeyRangeForClusteredIndex(
                std::numeric_limits<Int64>::min(),
                std::numeric_limits<Int64>::max(),
                rowkey_column_size),
            std::numeric_limits<Int64>::min(),
            std::numeric_limits<Int64>::max(),
        }, // full range
    };

    for (const auto & range : ranges)
    {
        // Test read
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream = builder.setColumnCache(column_cache)
                          .build(
                              dm_file,
                              *cols,
                              RowKeyRanges{range.range},
                              std::make_shared<ScanContext>()); // Filtered by read_range
        Int64 expect_first_pk = static_cast<int>(std::floor(std::max(0, range.start) / span_per_part)) * span_per_part;
        Int64 expect_last_pk = std::min(
            num_rows_write, //
            static_cast<int>(std::ceil(std::min(num_rows_write, range.end) / span_per_part)) * span_per_part
                + (range.end % span_per_part ? span_per_part : 0));
        // mock common handle
        auto common_handle_coldata = [this, expect_first_pk, expect_last_pk]() {
            std::vector<Int64> int_coldata = createNumbers<Int64>(expect_first_pk, expect_last_pk);
            Strings res;
            std::transform(int_coldata.begin(), int_coldata.end(), std::back_inserter(res), [this](Int64 v) {
                return genMockCommonHandle(v, rowkey_column_size);
            });
            return res;
        }();
        ASSERT_EQ(common_handle_coldata.size(), expect_last_pk - expect_first_pk);
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name}),
            createColumns({
                createColumn<String>(common_handle_coldata),
            }))
            << fmt::format(
                   "range: {}, first: {}, last: {}",
                   range.range.toDebugString(),
                   expect_first_pk,
                   expect_last_pk);
    }
}
CATCH

INSTANTIATE_TEST_CASE_P(
    DTFileMode, //
    DMFileClusteredIndexTest,
    testing::Values(DMFileMode::DirectoryLegacy, DMFileMode::DirectoryChecksum, DMFileMode::DirectoryMetaV2),
    paramToString);

/// DDL test cases
class DMFileDDLTest : public DMFileTest
{
public:
    /// Write some data into DMFile.
    /// return rows write, schema
    std::pair<size_t, ColumnDefines> prepareSomeDataToDMFile(bool i8_is_nullable = false)
    {
        size_t num_rows_write = 128;
        auto cols_before_ddl = DMTestEnv::getDefaultColumns();

        ColumnDefine i8_col(2, "i8", i8_is_nullable ? typeFromString("Nullable(Int8)") : typeFromString("Int8"));
        ColumnDefine f64_col(3, "f64", typeFromString("Float64"));
        cols_before_ddl->push_back(i8_col);
        cols_before_ddl->push_back(f64_col);

        reload(cols_before_ddl);

        {
            // Prepare write
            Block block = DMTestEnv::prepareSimpleWriteBlock(0, num_rows_write, false);
            if (!i8_is_nullable)
            {
                auto i8_coldata = createSignedNumbers(0, num_rows_write);
                block.insert(createColumn<Int8>(i8_coldata, i8_col.name, i8_col.id));
            }
            else
            {
                auto c = getExpectedI8Column(num_rows_write);
                c.name = i8_col.name;
                c.column_id = i8_col.id;
                block.insert(c);
            }

            block.insert(DB::tests::createColumn<Float64>(
                std::vector<Float64>(num_rows_write, 0.125),
                f64_col.name,
                f64_col.id));

            auto stream = std::make_unique<DMFileBlockOutputStream>(dbContext(), dm_file, *cols_before_ddl);
            DMFileBlockOutputStream::BlockProperty block_property;
            stream->writePrefix();
            stream->write(block, block_property);
            stream->writeSuffix();

            return {num_rows_write, *cols_before_ddl};
        }
    }

    static ColumnWithTypeAndName getExpectedI8Column(size_t num_rows_write)
    {
        auto i8_coldata = createSignedNumbers(0, num_rows_write);
        std::vector<Int32> nullmap(num_rows_write, 0);
        for (size_t i = 0; i < num_rows_write / 2; ++i)
        {
            i8_coldata[i] = 0;
            nullmap[i] = 1;
        }
        return createNullableColumn<Int8>(i8_coldata, nullmap);
    }
};

TEST_P(DMFileDDLTest, AddColumn)
try
{
    // Prepare some data before ddl
    const auto [num_rows_write, cols_before_ddl] = prepareSomeDataToDMFile();

    // Mock that we add new column after ddl
    auto cols_after_ddl = std::make_shared<ColumnDefines>();
    *cols_after_ddl = cols_before_ddl;
    // A new string column
    ColumnDefine new_s_col(100, "s", typeFromString(DataTypeString::getDefaultName()));
    cols_after_ddl->emplace_back(new_s_col);
    // A new int64 column with default value 5
    ColumnDefine new_i_col_with_default(101, "i", typeFromString("Int64"));
    new_i_col_with_default.default_value = Field(static_cast<Int64>(5));
    cols_after_ddl->emplace_back(new_i_col_with_default);

    {
        // Test read with new columns after ddl
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream = builder.setColumnCache(column_cache)
                          .build(
                              dm_file,
                              *cols_after_ddl,
                              RowKeyRanges{RowKeyRange::newAll(false, 1)},
                              std::make_shared<ScanContext>());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({"i8", "f64", new_s_col.name, new_i_col_with_default.name}),
            createColumns({
                // old cols
                createColumn<Int8>(createSignedNumbers(0, num_rows_write)),
                createColumn<Float64>(std::vector<Float64>(num_rows_write, 0.125)),
                // new cols
                createColumn<String>(Strings(num_rows_write, "")), // filled with empty
                createColumn<Int64>(std::vector<Int64>(num_rows_write, 5)), // filled with default value
            }));
    }
}
CATCH

TEST_P(DMFileDDLTest, UpcastColumnType)
try
{
    // Prepare some data before ddl
    const auto [num_rows_write, cols_before_ddl] = prepareSomeDataToDMFile();

    // Mock that we achange a column type from int8 -> int32, and its name to "i8_new" after ddl
    auto cols_after_ddl = std::make_shared<ColumnDefines>();
    *cols_after_ddl = cols_before_ddl;
    const ColumnDefine old_col = cols_before_ddl[3];
    ASSERT_TRUE(old_col.type->equals(*typeFromString("Int8")));
    ColumnDefine new_col = old_col;
    new_col.type = typeFromString("Int32");
    new_col.name = "i32_new";
    (*cols_after_ddl)[3] = new_col;

    {
        // Test read with new columns after ddl
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream = builder.setColumnCache(column_cache)
                          .build(
                              dm_file,
                              *cols_after_ddl,
                              RowKeyRanges{RowKeyRange::newAll(false, 1)},
                              std::make_shared<ScanContext>());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({new_col.name, "f64"}),
            createColumns({
                createColumn<Int32>(createSignedNumbers(0, num_rows_write)),
                // old cols
                createColumn<Float64>(std::vector<Float64>(num_rows_write, 0.125)),
            }));
    }
}
CATCH

TEST_P(DMFileDDLTest, NotNullToNull)
try
{
    // Prepare some data before ddl
    const auto [num_rows_write, cols_before_ddl] = prepareSomeDataToDMFile();

    // Mock that we achange a column type from int8 -> Nullable(int32), and its name to "i8_new" after ddl
    auto cols_after_ddl = std::make_shared<ColumnDefines>(cols_before_ddl);
    const ColumnDefine old_col = cols_before_ddl[3];
    ASSERT_TRUE(old_col.type->equals(*typeFromString("Int8")));
    ColumnDefine new_col = old_col;
    new_col.type = typeFromString("Nullable(Int32)");
    new_col.name = "i32_nullable";
    (*cols_after_ddl)[3] = new_col;

    {
        // Test read with new columns after ddl
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream = builder.setColumnCache(column_cache)
                          .build(
                              dm_file,
                              *cols_after_ddl,
                              RowKeyRanges{RowKeyRange::newAll(false, 1)},
                              std::make_shared<ScanContext>());
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({new_col.name, "f64"}),
            createColumns({
                createNullableColumn<Int32>(
                    createSignedNumbers(0, num_rows_write),
                    /*null_map=*/std::vector<Int32>(num_rows_write, 0)),
                createColumn<Float64>(std::vector<Float64>(num_rows_write, 0.125)),
            }));
    }
}
CATCH

TEST_P(DMFileDDLTest, NullToNotNull)
try
{
    // Prepare some data before ddl
    const auto [num_rows_write, cols_before_ddl] = prepareSomeDataToDMFile(true);

    // Mock that we achange a column type from Nullable(int8) -> int32, and its name to "i32" after ddl
    auto cols_after_ddl = std::make_shared<ColumnDefines>();
    *cols_after_ddl = cols_before_ddl;
    const ColumnDefine old_col = cols_before_ddl[3];
    ASSERT_TRUE(old_col.type->equals(*typeFromString("Nullable(Int8)")));
    ColumnDefine new_col = old_col;
    new_col.type = typeFromString("Int32");
    new_col.name = "i32";
    (*cols_after_ddl)[3] = new_col;

    {
        // Test read with new columns after ddl
        DMFileBlockInputStreamBuilder builder(dbContext());
        auto stream = builder.setColumnCache(column_cache)
                          .build(
                              dm_file,
                              *cols_after_ddl,
                              RowKeyRanges{RowKeyRange::newAll(false, 1)},
                              std::make_shared<ScanContext>());

        auto i32_coldata = createSignedNumbers(0, num_rows_write);
        for (size_t i = 0; i < num_rows_write / 2; ++i)
            i32_coldata[i] = 0;
        ASSERT_INPUTSTREAM_COLS_UR(
            stream,
            Strings({DMTestEnv::pk_name, new_col.name, "f64"}),
            createColumns({
                createColumn<Int64>(createNumbers<Int64>(0, num_rows_write)),
                createColumn<Int32>(i32_coldata),
                createColumn<Float64>(std::vector<Float64>(num_rows_write, 0.125)),
            }));
    }
}
CATCH

INSTANTIATE_TEST_CASE_P(
    DTFileMode, //
    DMFileDDLTest,
    testing::Values(DMFileMode::DirectoryLegacy, DMFileMode::DirectoryChecksum, DMFileMode::DirectoryMetaV2),
    paramToString);

} // namespace DB::DM::tests
