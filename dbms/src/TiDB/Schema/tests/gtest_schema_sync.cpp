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
#include <Common/FailPoint.h>
#include <Common/SyncPoint/SyncPoint.h>
#include <Common/TiFlashMetrics.h>
#include <Common/setThreadName.h>
#include <Databases/DatabaseTiFlash.h>
#include <Databases/IDatabase.h>
#include <Debug/MockKVStore/MockUtils.h>
#include <Debug/MockTiDB.h>
#include <Debug/TiFlashTestEnv.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterDropQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTDropQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/IAST.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/DeltaMerge/DeltaMergeStore.h>
#include <Storages/DeltaMerge/Filter/RSOperator.h>
#include <Storages/DeltaMerge/Index/VectorIndex/tests/gtest_dm_vector_index_utils.h>
#include <Storages/DeltaMerge/tests/DMTestEnv.h>
#include <Storages/IManageableStorage.h>
#include <Storages/KVStore/Decode/PartitionStreams.h>
#include <Storages/KVStore/Decode/RegionBlockReader.h>
#include <Storages/KVStore/MultiRaft/Spill/RegionUncommittedDataList.h>
#include <Storages/KVStore/Region.h>
#include <Storages/KVStore/TMTContext.h>
#include <Storages/KVStore/Types.h>
#include <Storages/StorageDeltaMerge.h>
#include <Storages/registerStorages.h>
#include <TestUtils/TiFlashTestBasic.h>
#include <TiDB/Decode/DatumCodec.h>
#include <TiDB/Decode/RowCodec.h>
#include <TiDB/Schema/SchemaBuilder.h>
#include <TiDB/Schema/SchemaSyncService.h>
#include <TiDB/Schema/TiDBSchemaManager.h>
#include <common/defines.h>
#include <common/logger_useful.h>
#include <grpcpp/server_builder.h>
#include <gtest/gtest.h>
#include <kvproto/tikvpb.grpc.pb.h>

#include <atomic>
#include <ext/scope_guard.h>
#include <filesystem>
#include <future>
#include <limits>
#include <map>
#include <memory>

namespace DB
{
namespace FailPoints
{
extern const char exception_before_rename_table_old_meta_removed[];
extern const char force_context_path[];
extern const char force_get_dropped_table_info_in_schema_sync[];
extern const char force_set_num_regions_for_table[];
extern const char random_ddl_fail_when_rename_partitions[];
extern const char exception_before_schema_store_update[];
extern const char exception_before_schema_metadata_persist[];
} // namespace FailPoints

// defined in StorageSystemDTLocalIndexes.cpp
std::optional<DM::LocalIndexesStats> getLocalIndexesStatsFromStorage(const StorageDeltaMergePtr & dm_storage);
} // namespace DB
namespace DB::tests
{
class SchemaSyncTest : public ::testing::Test
{
public:
    SchemaSyncTest()
        : global_ctx(TiFlashTestEnv::getGlobalContext())
    {}

    static void SetUpTestCase()
    {
        try
        {
            registerStorages();
        }
        catch (DB::Exception &)
        {
            // Maybe another test has already registed, ignore exception here.
        }

        FailPointHelper::enableFailPoint(FailPoints::force_context_path);
    }

    static void TearDownTestCase() { FailPointHelper::disableFailPoint(FailPoints::force_context_path); }

    void SetUp() override
    {
        // unit test.
        // Get DBInfo/TableInfo from MockTiDB, but create table with names `t_${table_id}`
        auto cluster = std::make_shared<pingcap::kv::Cluster>();
        schema_sync_manager = std::make_unique<TiDBSchemaSyncerManager>(
            cluster,
            /*mock_getter*/ true,
            /*mock_mapper*/ false);

        // disable schema sync timer
        global_ctx.getSchemaSyncService().reset();
        recreateMetadataPath();
    }

    void TearDown() override
    {
        for (auto & [db_name, db_id] : MockTiDB::instance().getDatabases())
        {
            UNUSED(db_id);
            MockTiDB::instance().dropDB(global_ctx, db_name, false);
        }
        for (auto & db : global_ctx.getDatabases())
        {
            mustDropSyncedDatabase(db.first);
        }

        // restore schema sync timer
        if (!global_ctx.getSchemaSyncService())
            global_ctx.initializeSchemaSyncService();
    }

    // Sync schema info from TiDB/MockTiDB to TiFlash
    void refreshSchema()
    {
        try
        {
            schema_sync_manager->syncSchemas(global_ctx, NullspaceID);
        }
        catch (Exception & e)
        {
            if (e.code() == ErrorCodes::FAIL_POINT_ERROR)
            {
                LOG_WARNING(Logger::get(), "{}", e.message());
                return;
            }
            else
            {
                throw;
            }
        }
    }

    void refreshTableSchema(TableID table_id)
    {
        try
        {
            schema_sync_manager->syncTableSchema(global_ctx, NullspaceID, table_id);
        }
        catch (Exception & e)
        {
            if (e.code() == ErrorCodes::FAIL_POINT_ERROR)
            {
                LOG_WARNING(Logger::get(), "{}", e.message());
                return;
            }
            else
            {
                throw;
            }
        }
    }

    TiDB::TableInfo persistedTableInfo(const ManageableStoragePtr & storage)
    {
        const auto database = global_ctx.getDatabase(storage->getDatabaseName());
        const auto ast = database->getCreateTableQuery(global_ctx, storage->getTableName());
        const auto & engine = *typeid_cast<const ASTCreateQuery &>(*ast).storage->engine;
        const auto & field = typeid_cast<const ASTLiteral &>(*engine.arguments->children.at(1)).value;
        return TiDB::TableInfo(field.safeGet<String>(), NullspaceID);
    }

    NGramBloomColumnSizes persistedNGramBloomColumns(const ManageableStoragePtr & storage)
    {
        return persistedTableInfo(storage).tiflash_ngram_bloom;
    }

    // Reset the schema syncer to mock TiFlash shutdown
    void resetSchemas() { schema_sync_manager->reset(NullspaceID); }

    // Get the TiFlash synced table
    ManageableStoragePtr mustGetSyncedTable(TableID table_id)
    {
        auto & flash_ctx = global_ctx.getTMTContext();
        auto & flash_storages = flash_ctx.getStorages();
        auto tbl = flash_storages.get(NullspaceID, table_id);
        RUNTIME_CHECK_MSG(tbl, "Can not find table in TiFlash instance! table_id={}", table_id);
        return tbl;
    }

    // Get the TiFlash synced table
    // `db_name`, `tbl_name` is the name from the TiDB-server side
    ManageableStoragePtr mustGetSyncedTableByName(const String & db_name, const String & tbl_name)
    {
        auto & flash_ctx = global_ctx.getTMTContext();
        auto & flash_storages = flash_ctx.getStorages();
        auto mock_tbl = MockTiDB::instance().getTableByName(db_name, tbl_name);
        auto tbl = flash_storages.get(NullspaceID, mock_tbl->id());
        RUNTIME_CHECK_MSG(tbl, "Can not find table in TiFlash instance! db_name={}, tbl_name={}", db_name, tbl_name);
        return tbl;
    }

    DatabasePtr getTiFlashDatabase(const String & db_name)
    {
        auto [ok, db_id] = MockTiDB::instance().getDBIDByName(db_name);
        if (!ok)
            return nullptr;
        return global_ctx.tryGetDatabase(fmt::format("db_{}", db_id));
    }

    /*
     * Helper methods work with `db_${database_id}`.`t_${table_id}` in the TiFlash side
     */

    void mustDropSyncedTable(const String & db_idname, const String & tbl_idname)
    {
        auto drop_query = std::make_shared<ASTDropQuery>();
        drop_query->database = db_idname;
        drop_query->table = tbl_idname;
        drop_query->if_exists = false;
        ASTPtr ast_drop_query = drop_query;
        InterpreterDropQuery drop_interpreter(ast_drop_query, global_ctx);
        drop_interpreter.execute();
    }

    void mustDropSyncedDatabase(const String & db_idname)
    {
        auto drop_query = std::make_shared<ASTDropQuery>();
        drop_query->database = db_idname;
        drop_query->if_exists = false;
        InterpreterDropQuery drop_interpreter(drop_query, global_ctx);
        drop_interpreter.execute();
    }

    static std::optional<Timestamp> lastGcSafePoint(const SchemaSyncServicePtr & sync_service, KeyspaceID keyspace_id)
    {
        return sync_service->lastGcSafePoint(keyspace_id);
    }

private:
    static void recreateMetadataPath()
    {
        String path = TiFlashTestEnv::getContext()->getPath();
        auto p = path + "/metadata/";
        TiFlashTestEnv::tryRemovePath(p, /*recreate=*/true);
        p = path + "/data/";
        TiFlashTestEnv::tryRemovePath(p, /*recreate=*/true);
    }

protected:
    Context & global_ctx;

    std::unique_ptr<TiDBSchemaSyncerManager> schema_sync_manager;
};


TEST_F(SchemaSyncTest, SchemaReadWatermarkLifecycle)
{
    const String db_name = "watermark_db";
    MockTiDB::instance().newDataBase(db_name);
    const auto [exists, db_id] = MockTiDB::instance().getDBIDByName(db_name);
    ASSERT_TRUE(exists);
    auto cols = ColumnsDescription({{"col1", typeFromString("Int64")}, {"col2", typeFromString("Int64")}});
    const auto table_id = MockTiDB::instance().newTable(db_name, "t", cols, 10, "");
    refreshSchema();
    auto storage = mustGetSyncedTable(table_id);
    auto snapshot = [&] {
        auto lock = storage->lockStructureForShare(getThreadNameAndID());
        return storage->getSchemaSnapshotAndBlockForDecoding(lock, false, true).first;
    };
    EXPECT_EQ(snapshot()->schema_read_tso, 0);

    MockSchemaGetter getter;
    DatabaseInfoCache databases;
    TableIDMap table_id_map(Logger::get("SchemaReadWatermarkTest"));
    SchemaBuilder<MockSchemaGetter, SchemaNameMapper> builder(getter, global_ctx, databases, table_id_map);
    getter.read_tso = 100;
    ASSERT_TRUE(builder.applyTable(db_id, table_id, table_id, false));
    auto old_snapshot = snapshot();
    EXPECT_EQ(old_snapshot->schema_read_tso, 100);
    // Same schema content, but another complete read may advance the watermark.
    getter.read_tso = 200;
    ASSERT_TRUE(builder.applyTable(db_id, table_id, table_id, false));
    EXPECT_EQ(snapshot()->schema_read_tso, 200);
    EXPECT_EQ(old_snapshot->schema_read_tso, 100);
    EXPECT_NE(snapshot()->decoding_schema_epoch, old_snapshot->decoding_schema_epoch);

    // A delayed older request cannot overwrite the newer schema/certificate.
    const auto published_snapshot = snapshot();
    getter.read_tso = 150;
    ASSERT_TRUE(builder.applyTable(db_id, table_id, table_id, false));
    EXPECT_EQ(snapshot(), published_snapshot);
    EXPECT_EQ(snapshot()->schema_read_tso, 200);

    // Reads without a current snapshot proof cannot certify cached schema.
    getter.read_tso = 0;
    ASSERT_TRUE(builder.applyTable(db_id, table_id, table_id, false));
    EXPECT_EQ(snapshot()->schema_read_tso, 0);
    getter.read_tso = 300;
    ASSERT_TRUE(builder.applyTable(db_id, table_id, table_id, false));
    EXPECT_EQ(snapshot()->schema_read_tso, 300);
    EXPECT_EQ(old_snapshot->schema_read_tso, 100);
}

TEST_F(SchemaSyncTest, SchemaReadWatermarkApplyAfterSchemaFailure)
{
    const String db_name = "watermark_schema_failure_db";
    MockTiDB::instance().newDataBase(db_name);
    const auto columns = ColumnsDescription(
        {{"col1", typeFromString("Int64")}, {"col2", typeFromString("Int64")}, {"col3", typeFromString("Int64")}});
    for (bool replace_column_id : {false, true})
    {
        for (const auto * failpoint :
             {FailPoints::exception_before_schema_store_update, FailPoints::exception_before_schema_metadata_persist})
        {
            SCOPED_TRACE(fmt::format("replace_column_id={} failpoint={}", replace_column_id, failpoint));
            const auto table_name = fmt::format("t_{}_{}", replace_column_id, failpoint);
            const auto table_id = MockTiDB::instance().newTable(db_name, table_name, columns, 10, "");
            refreshSchema();
            refreshTableSchema(table_id);
            auto storage = mustGetSyncedTable(table_id);
            auto old_info = storage->getTableInfo();
            ASSERT_EQ(old_info.columns.size(), 3);
            auto snapshot = [&] {
                auto lock = storage->lockStructureForShare(getThreadNameAndID());
                return storage->getSchemaSnapshotAndBlockForDecoding(lock, false, true).first;
            };
            auto apply_schema = [&](TiDB::TableInfo & info, UInt64 tso) {
                auto lock = storage->lockForAlter(getThreadNameAndID());
                storage->alterSchemaChange(
                    lock,
                    info,
                    storage->getDatabaseName(),
                    storage->getTableName(),
                    global_ctx,
                    tso,
                    /*from_history=*/false);
            };
            apply_schema(old_info, 100);
            const auto old_snapshot = snapshot();
            auto new_info = old_info;
            const auto removed_id = new_info.columns.back().id;
            if (replace_column_id)
                ++new_info.columns.back().id;
            else
                new_info.columns.pop_back();
            MockTiDB::instance().getTableByName(db_name, table_name)->table_info = new_info;
            {
                FailPointHelper::enableFailPoint(failpoint);
                SCOPE_EXIT({ FailPointHelper::disableFailPoint(failpoint); });
                EXPECT_THROW(apply_schema(new_info, 200), DB::Exception);
            }

            const auto failed_snapshot = snapshot();
            if (failpoint == FailPoints::exception_before_schema_store_update)
            {
                EXPECT_EQ(failed_snapshot, old_snapshot);
                EXPECT_EQ(failed_snapshot->schema_read_tso, 100);
            }
            else
            {
                EXPECT_NE(failed_snapshot, old_snapshot);
                EXPECT_EQ(failed_snapshot->getColId2DefPosMap().count(removed_id), 0);
                EXPECT_EQ(failed_snapshot->schema_read_tso, 0);
            }
            auto region = RegionBench::makeRegionForTable(999, table_id, 0, 100);
            const auto sync_before = GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value();
            HandleID handle = 1;
            auto apply_rows = [&](const TiDB::TableInfo & info, const std::vector<Field> & values, UInt64 tso) {
                for (bool row_v2 : {false, true})
                {
                    SCOPED_TRACE(row_v2);
                    WriteBufferFromOwnString encoded;
                    if (row_v2)
                        encodeRowV2(info, values, encoded);
                    else
                        encodeRowV1(info, values, encoded);
                    auto value = std::make_shared<const TiKVValue>(encoded.releaseStr());
                    auto raw_key = RecordKVFormat::decodeTiKVKey(RecordKVFormat::genKey(table_id, handle++));
                    RegionDataReadInfoList rows;
                    rows.emplace_back(RecordKVFormat::getRawTiDBPK(raw_key), UInt8(Region::PutFlag), tso, value);
                    EXPECT_NO_THROW(writeRegionDataToStorage(global_ctx, region, rows, Logger::get()));
                }
            };
            // A failure before the store update must keep the old snapshot usable.
            // A failure after the update rebuilds from matching new columns/info,
            // with no watermark until persistence succeeds.
            apply_rows(old_info, {Int64(111), Int64(222), Int64(333)}, 50);
            const bool columns_updated = failpoint == FailPoints::exception_before_schema_metadata_persist;
            if (columns_updated)
            {
                // Without a watermark, an unknown old column must take the
                // schema-sync/force-decode fallback for both row formats.
                EXPECT_EQ(GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value(), sync_before + 2);
                EXPECT_EQ(snapshot()->schema_read_tso, 0); // Mock syncs do not provide a read TSO.
            }
            else
                EXPECT_EQ(snapshot(), failed_snapshot);
            const bool needs_sync = replace_column_id && failpoint == FailPoints::exception_before_schema_store_update;
            if (needs_sync)
            {
                // A new column beyond the retained watermark must still reach
                // the normal decode-failure -> schema-sync retry path.
                apply_rows(new_info, {Int64(111), Int64(222), Int64(444)}, 125);
            }
            apply_schema(new_info, 150);
            const auto new_snapshot = snapshot();
            EXPECT_EQ(new_snapshot->schema_read_tso, 150);
            EXPECT_EQ(new_snapshot->getColId2DefPosMap().count(removed_id), 0);
            std::vector<Field> values{Int64(111), Int64(222)};
            if (replace_column_id)
                values.emplace_back(Int64(444));
            apply_rows(new_info, values, 125);
            const auto expected_syncs = columns_updated ? 2 : (replace_column_id ? 1 : 0);
            EXPECT_EQ(GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value(), sync_before + expected_syncs);

            auto dm_storage = std::dynamic_pointer_cast<StorageDeltaMerge>(storage);
            auto streams
                = dm_storage->getStore()
                      ->readRaw(global_ctx, global_ctx.getSettingsRef(), *new_snapshot->column_defines, 1, true);
            size_t count = 0;
            for (auto & stream : streams)
            {
                stream->readPrefix();
                while (auto block = stream->read())
                {
                    for (size_t row = 0; row < block.rows(); ++row)
                    {
                        EXPECT_EQ((*block.getByName("col1").column)[row].safeGet<Int64>(), 111);
                        EXPECT_EQ((*block.getByName("col2").column)[row].safeGet<Int64>(), 222);
                        if (replace_column_id)
                        {
                            const auto row_handle
                                = (*block.getByName(MutSup::extra_handle_column_name).column)[row].safeGet<Int64>();
                            EXPECT_EQ(
                                (*block.getByName("col3").column)[row].safeGet<Int64>(),
                                row_handle <= 2 ? 0 : 444);
                        }
                        ++count;
                    }
                }
                stream->readSuffix();
            }
            EXPECT_EQ(count, needs_sync ? 6 : 4);
        }
    }
}

TEST_F(SchemaSyncTest, SchemaReadWatermarkPartialUpdateFailurePreservesNewColumn)
try
{
    const String db_name = "watermark_partial_failure_db";
    MockTiDB::instance().newDataBase(db_name);
    for (bool row_v2 : {false, true})
    {
        SCOPED_TRACE(row_v2);
        const auto table_name = fmt::format("t_{}", row_v2);
        const auto columns = ColumnsDescription({{"col1", typeFromString("Int64")}});
        const auto table_id = MockTiDB::instance().newTable(db_name, table_name, columns, 10, "");
        refreshSchema();
        refreshTableSchema(table_id);
        auto storage = mustGetSyncedTable(table_id);
        // Emulate a replica-info update copying local metadata before a complete
        // schema read introduces col2. Fixing that caller's race is separate.
        auto stale_info = storage->getTableInfo();
        ASSERT_EQ(stale_info.columns.size(), 1);
        MockTiDB::instance().addColumnToTable(db_name, table_name, {"col2", typeFromString("Int64")}, Field(Int64(0)));
        auto full_info = MockTiDB::instance().getTableByName(db_name, table_name)->table_info;
        const auto new_column_id = full_info.columns.back().id;
        auto apply_schema = [&](TiDB::TableInfo & info, UInt64 tso) {
            auto lock = storage->lockForAlter(getThreadNameAndID());
            storage->alterSchemaChange(
                lock,
                info,
                storage->getDatabaseName(),
                storage->getTableName(),
                global_ctx,
                tso,
                /*from_history=*/false);
        };
        auto snapshot = [&] {
            auto lock = storage->lockStructureForShare(getThreadNameAndID());
            return storage->getSchemaSnapshotAndBlockForDecoding(lock, false, true).first;
        };
        apply_schema(full_info, 200);
        const auto full_snapshot = snapshot();
        ASSERT_EQ(full_snapshot->schema_read_tso, 200);
        ASSERT_EQ(full_snapshot->getColId2DefPosMap().count(new_column_id), 1);
        ++stale_info.replica_info.count;
        {
            FailPointHelper::enableFailPoint(FailPoints::exception_before_schema_metadata_persist);
            SCOPE_EXIT({ FailPointHelper::disableFailPoint(FailPoints::exception_before_schema_metadata_persist); });
            EXPECT_THROW(apply_schema(stale_info, 0), DB::Exception);
        }
        const auto failed_snapshot = snapshot();
        ASSERT_EQ(failed_snapshot->getColId2DefPosMap().count(new_column_id), 0);
        EXPECT_EQ(failed_snapshot->schema_read_tso, 0);
        EXPECT_EQ(full_snapshot->schema_read_tso, 200);

        WriteBufferFromOwnString encoded;
        if (row_v2)
            encodeRowV2(full_info, {Int64(111), Int64(222)}, encoded);
        else
            encodeRowV1(full_info, {Int64(111), Int64(222)}, encoded);
        auto raw_key = RecordKVFormat::decodeTiKVKey(RecordKVFormat::genKey(table_id, 1));
        RegionDataReadInfoList rows;
        rows.emplace_back(
            RecordKVFormat::getRawTiDBPK(raw_key),
            UInt8(Region::PutFlag),
            150,
            std::make_shared<const TiKVValue>(encoded.releaseStr()));
        auto region = RegionBench::makeRegionForTable(999, table_id, 0, 100);
        const auto sync_before = GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value();
        const auto skip_before = GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value();
        writeRegionDataToStorage(global_ctx, region, rows, Logger::get());
        EXPECT_EQ(GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value(), sync_before + 1);
        EXPECT_EQ(GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value(), skip_before);

        // Restoring the schema after apply cannot recover a value already skipped.
        // Check the actual stored col2 value, not just the decode/sync counters.
        apply_schema(full_info, 300);
        auto dm_storage = std::dynamic_pointer_cast<StorageDeltaMerge>(storage);
        auto streams = dm_storage->getStore()->readRaw(
            global_ctx,
            global_ctx.getSettingsRef(),
            dm_storage->getStore()->getTableColumns(),
            1,
            true);
        size_t count = 0;
        for (auto & stream : streams)
        {
            stream->readPrefix();
            while (auto block = stream->read())
            {
                for (size_t row = 0; row < block.rows(); ++row)
                {
                    EXPECT_EQ((*block.getByName("col1").column)[row].safeGet<Int64>(), 111);
                    EXPECT_EQ((*block.getByName("col2").column)[row].safeGet<Int64>(), 222);
                    ++count;
                }
            }
            stream->readSuffix();
        }
        EXPECT_EQ(count, 1);
    }
}
CATCH

TEST_F(SchemaSyncTest, SchemaReadWatermarkCommittedApply)
{
    const String db_name = "watermark_apply_db";
    MockTiDB::instance().newDataBase(db_name);
    auto cols = ColumnsDescription({{"col1", typeFromString("Int64")}, {"col2", typeFromString("Int64")}});
    const auto table_id = MockTiDB::instance().newTable(db_name, "t", cols, 10, "");
    refreshSchema();
    auto storage = mustGetSyncedTable(table_id);
    auto table_info = storage->getTableInfo();
    ASSERT_EQ(table_info.columns.size(), 2);
    table_info.columns.back().id = 3;
    {
        auto lock = storage->lockForAlter(getThreadNameAndID());
        storage->alterSchemaChange(
            lock,
            table_info,
            storage->getDatabaseName(),
            storage->getTableName(),
            global_ctx,
            200,
            /*from_history=*/false);
    }
    auto write_info = table_info;
    auto old_column = table_info.columns.back();
    old_column.id = 2;
    old_column.name = "old_col2";
    write_info.columns.insert(write_info.columns.begin() + 1, old_column);
    WriteBufferFromOwnString encoded;
    encodeRowV2(write_info, {Int64(111), Int64(222), Int64(333)}, encoded);
    auto row_value = std::make_shared<const TiKVValue>(encoded.releaseStr());
    auto region = RegionBench::makeRegionForTable(999, table_id, 0, 100);
    const auto sync_before = GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value();
    const auto skip_before = GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value();
    for (HandleID handle : {1, 2})
    {
        auto raw_key = RecordKVFormat::decodeTiKVKey(RecordKVFormat::genKey(table_id, handle));
        RegionDataReadInfoList rows;
        rows.emplace_back(RecordKVFormat::getRawTiDBPK(raw_key), UInt8(Region::PutFlag), UInt64(100), row_value);
        writeRegionDataToStorage(global_ctx, region, rows, Logger::get("WatermarkApplyTest"));
    }
    EXPECT_EQ(GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value(), sync_before);
    EXPECT_EQ(GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value(), skip_before + 2);

    // A historical-looking row beyond R must still synchronize, even when its
    // unknown column ID is below a known column ID. Keep the mock upstream
    // schema consistent so the ordinary retry exercises the complete chain.
    MockTiDB::instance().getTableByName(db_name, "t")->table_info = table_info;
    auto raw_key = RecordKVFormat::decodeTiKVKey(RecordKVFormat::genKey(table_id, 3));
    RegionDataReadInfoList newer_rows;
    newer_rows.emplace_back(RecordKVFormat::getRawTiDBPK(raw_key), UInt8(Region::PutFlag), UInt64(300), row_value);
    writeRegionDataToStorage(global_ctx, region, newer_rows, Logger::get("WatermarkApplyTest"));
    EXPECT_EQ(GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value(), sync_before + 1);
    EXPECT_EQ(GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value(), skip_before + 2);
}


TEST_F(SchemaSyncTest, SchemaReadWatermarkPreservedAcrossTableStateChanges)
{
    const String db_name = "watermark_special_db";
    MockTiDB::instance().newDataBase(db_name);
    auto cols = ColumnsDescription({{"col1", typeFromString("Int64")}});
    for (bool partition : {false, true})
    {
        const auto table_id = MockTiDB::instance().newTable(db_name, partition ? "p" : "t", cols, 10, "");
        refreshSchema();
        refreshTableSchema(table_id);
        auto storage = mustGetSyncedTable(table_id);
        auto table_info = storage->getTableInfo();
        auto snapshot = [&] {
            auto lock = storage->lockStructureForShare(getThreadNameAndID());
            return storage->getSchemaSnapshotAndBlockForDecoding(lock, false, true).first;
        };
        auto apply = [&](UInt64 tso) {
            auto lock = storage->lockForAlter(getThreadNameAndID());
            storage->alterSchemaChange(
                lock,
                table_info,
                storage->getDatabaseName(),
                storage->getTableName(),
                global_ctx,
                tso,
                /*from_history=*/false);
        };
        apply(100);
        const auto old_schema = snapshot();
        EXPECT_EQ(old_schema->schema_read_tso, 100);
        if (partition)
        {
            table_info.is_partition_table = true;
            table_info.belonging_table_id = table_id + 100;
            apply(200);
            EXPECT_EQ(snapshot()->schema_read_tso, 200);
            table_info.is_partition_table = false;
            table_info.belonging_table_id = InvalidTableID;
        }
        else
        {
            auto tombstone = [&](bool recover) {
                AlterCommand command;
                command.type = recover ? AlterCommand::RECOVER : AlterCommand::TOMBSTONE;
                command.tombstone = 200;
                auto lock = storage->lockForAlter(getThreadNameAndID());
                AlterCommands commands;
                commands.push_back(command);
                storage->alter(lock, commands, storage->getDatabaseName(), storage->getTableName(), global_ctx);
            };
            tombstone(false);
            EXPECT_EQ(snapshot(), old_schema);
            apply(200);
            const auto tombstone_schema = snapshot();
            EXPECT_EQ(tombstone_schema->schema_read_tso, 200);
            tombstone(true);
            EXPECT_EQ(snapshot(), tombstone_schema);
        }
        apply(300);
        EXPECT_EQ(snapshot()->schema_read_tso, 300);
        EXPECT_EQ(old_schema->schema_read_tso, 100);
    }
}

class SchemaWatermarkBoundaryTest : public SchemaSyncTest
{
protected:
    void SetUp() override
    {
        SchemaSyncTest::SetUp();
        MockTiDB::instance().newDataBase(db_name);
        auto cols = ColumnsDescription({{"col1", typeFromString("Int64")}, {"col3", typeFromString("Int64")}});
        table_id = MockTiDB::instance().newTable(db_name, "t", cols, 10, "");
        refreshSchema();
        storage = mustGetSyncedTable(table_id);
        table_info = storage->getTableInfo();
        table_info.columns.back().id = 3;
        applySchema(table_info, 100);
    }

    void applySchema(const TiDB::TableInfo & info, UInt64 tso)
    {
        MockTiDB::instance().getTableByName(db_name, "t")->table_info = info;
        MockSchemaGetter getter;
        getter.read_tso = tso;
        DatabaseInfoCache databases;
        TableIDMap mapping(Logger::get());
        SchemaBuilder<MockSchemaGetter, SchemaNameMapper> builder(getter, global_ctx, databases, mapping);
        const auto db_id = MockTiDB::instance().getDBIDByName(db_name).second;
        ASSERT_TRUE(builder.applyTable(db_id, table_id, table_id, false));
    }

    DecodingStorageSchemaSnapshotConstPtr snapshot(bool with_version = true)
    {
        auto lock = storage->lockStructureForShare(getThreadNameAndID());
        return storage->getSchemaSnapshotAndBlockForDecoding(lock, false, with_version).first;
    }

    std::shared_ptr<const TiKVValue> historicalRow(const TiDB::TableInfo & info, bool row_v2 = true)
    {
        auto write_info = info;
        auto extra = info.columns.front();
        extra.id = 2;
        extra.name = "old_col2";
        write_info.columns.insert(write_info.columns.begin() + 1, extra);
        std::vector<Field> values{Int64(111), Int64(222), Int64(333)};
        if (info.columns.size() == 3)
            values.emplace_back(Int64(444));
        WriteBufferFromOwnString encoded;
        if (row_v2)
            encodeRowV2(write_info, values, encoded);
        else
            encodeRowV1(write_info, values, encoded);
        return std::make_shared<const TiKVValue>(encoded.releaseStr());
    }

    RegionDataReadInfoList committedRows(
        const std::shared_ptr<const TiKVValue> & value,
        UInt64 commit_ts,
        HandleID handle = 1)
    {
        auto raw_key = RecordKVFormat::decodeTiKVKey(RecordKVFormat::genKey(table_id, handle));
        RegionDataReadInfoList rows;
        rows.emplace_back(RecordKVFormat::getRawTiDBPK(raw_key), UInt8(Region::PutFlag), commit_ts, value);
        return rows;
    }

    const String db_name = "watermark_boundary_db";
    TableID table_id = 0;
    ManageableStoragePtr storage;
    TiDB::TableInfo table_info;
};

TEST_F(SchemaWatermarkBoundaryTest, OrdinaryAlterRejectsDelayedColumns)
{
    auto store = std::static_pointer_cast<StorageDeltaMerge>(storage)->getStore();
    table_info.columns.back().name = "newer";
    applySchema(table_info, 300);
    ASSERT_TRUE(store->getHeader()->has("newer"));

    table_info.columns.back().name = "delayed";
    applySchema(table_info, 200);
    EXPECT_EQ(storage->getTableInfo().columns.back().name, "newer");
    EXPECT_TRUE(store->getHeader()->has("newer"));
    EXPECT_FALSE(store->getHeader()->has("delayed"));
    EXPECT_EQ(persistedTableInfo(storage).columns.back().name, "newer");
    EXPECT_EQ(snapshot()->schema_read_tso, 300);
}

TEST_F(SchemaWatermarkBoundaryTest, NGramBloomStoreInitBeforeSchemaPublication)
{
    auto dm = std::static_pointer_cast<StorageDeltaMerge>(storage);
    table_info.columns.back().tp = TiDB::TypeString;
    table_info.tiflash_ngram_bloom = {{3, NGramSize::Trigram}};
    applySchema(table_info, 150);
    ASSERT_FALSE(dm->getStoreIfInited());

    // Replace col3 with a new physical column while the store is still lazy.
    auto next = table_info;
    next.columns.back().id = 4;
    next.columns.back().name = "col4";
    next.tiflash_ngram_bloom = {{4, NGramSize::Bigram}};
    auto point = SyncPointCtl::enableInScope("schema_watermark_before_store_update");
    auto ddl = std::async(std::launch::async, [&] { applySchema(next, 200); });
    point.waitAndPause();
    DM::DeltaMergeStorePtr store;
    {
        SCOPE_EXIT({ point.next(); });
        // First access must see the old column and its matching writer configuration together.
        store = dm->getStore();
        EXPECT_TRUE(store->getHeader()->has("col3"));
        EXPECT_FALSE(store->getHeader()->has("col4"));
        EXPECT_EQ(store->getNGramBloomColumns(), table_info.tiflash_ngram_bloom);
    }
    ddl.get();

    EXPECT_EQ(dm->getStore(), store);
    EXPECT_FALSE(store->getHeader()->has("col3"));
    EXPECT_TRUE(store->getHeader()->has("col4"));
    EXPECT_EQ(store->getNGramBloomColumns(), next.tiflash_ngram_bloom);
    EXPECT_EQ(storage->getTableInfo().tiflash_ngram_bloom, next.tiflash_ngram_bloom);
    EXPECT_EQ(persistedNGramBloomColumns(storage), next.tiflash_ngram_bloom);
}

#ifndef NDEBUG
TEST_F(SchemaWatermarkBoundaryTest, NGramBloomStoreInitAfterFailedSchemaPersistence)
{
    auto dm = std::static_pointer_cast<StorageDeltaMerge>(storage);
    auto next = table_info;
    auto column = next.columns.back();
    column.id = 4;
    column.name = "col4";
    column.tp = TiDB::TypeString;
    next.columns.push_back(column);
    next.tiflash_ngram_bloom = {{4, NGramSize::Bigram}};
    {
        FailPointHelper::enableFailPoint(FailPoints::exception_before_schema_metadata_persist);
        SCOPE_EXIT({ FailPointHelper::disableFailPoint(FailPoints::exception_before_schema_metadata_persist); });
        EXPECT_THROW(applySchema(next, 200), DB::Exception);
    }

    // The new columns are ready for decoding. The SET must wait for a successful metadata write.
    ASSERT_FALSE(dm->getStoreIfInited());
    auto store = dm->getStore();
    EXPECT_TRUE(store->getHeader()->has("col4"));
    EXPECT_TRUE(store->getNGramBloomColumns().empty());
    EXPECT_TRUE(persistedNGramBloomColumns(storage).empty());
    EXPECT_TRUE(storage->getTableInfo().tiflash_ngram_bloom.empty());
    EXPECT_EQ(persistedTableInfo(storage).columns.size(), table_info.columns.size());

    EXPECT_EQ(snapshot()->schema_read_tso, 0);

    // A configuration-only retry must finish the interrupted ALTER with the local columns.
    {
        auto lock = storage->lockForAlter(getThreadNameAndID());
        storage->alterNGramBloomColumns(lock, next, global_ctx, 200);
    }
    EXPECT_EQ(dm->getStore(), store);
    EXPECT_EQ(persistedTableInfo(storage).columns.back().name, "col4");
    EXPECT_EQ(snapshot()->schema_read_tso, 0);
    applySchema(next, 200);
    EXPECT_EQ(snapshot()->schema_read_tso, 200);
    EXPECT_EQ(storage->getTableInfo().tiflash_ngram_bloom, next.tiflash_ngram_bloom);
    EXPECT_EQ(store->getNGramBloomColumns(), next.tiflash_ngram_bloom);
    EXPECT_EQ(persistedNGramBloomColumns(storage), next.tiflash_ngram_bloom);
}
#endif

TEST_F(SchemaWatermarkBoundaryTest, TombstonePreservesHistoricalColumnDecode)
{
    const auto old_schema = snapshot();
    auto region = RegionBench::makeRegionForTable(999, table_id, 0, 100);
    const auto sync_before = GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value();
    const auto skip_before = GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value();
    auto tombstone = [&](bool recover) {
        AlterCommand command;
        command.type = recover ? AlterCommand::RECOVER : AlterCommand::TOMBSTONE;
        command.tombstone = 200;
        AlterCommands commands;
        commands.push_back(command);
        auto lock = storage->lockForAlter(getThreadNameAndID());
        storage->alter(lock, commands, storage->getDatabaseName(), storage->getTableName(), global_ctx);
    };
    HandleID handle = 1;
    auto apply_rows = [&](UInt64 commit_ts) {
        for (bool row_v2 : {false, true})
        {
            SCOPED_TRACE(row_v2);
            auto rows = committedRows(historicalRow(table_info, row_v2), commit_ts, handle++);
            writeRegionDataToStorage(global_ctx, region, rows, Logger::get());
        }
    };

    tombstone(false);
    ASSERT_TRUE(storage->isTombstone());
    EXPECT_EQ(snapshot(), old_schema);
    apply_rows(50);

    // A complete read can publish a newer pair while the table is tombstoned.
    // This also exercises snapshot creation without the tombstone filter.
    applySchema(table_info, 200);
    const auto new_schema = snapshot();
    ASSERT_EQ(new_schema->schema_read_tso, 200);
    ASSERT_TRUE(storage->isTombstone());
    apply_rows(150);

    tombstone(true);
    ASSERT_FALSE(storage->isTombstone());
    EXPECT_EQ(snapshot(), new_schema);
    apply_rows(150);
    EXPECT_EQ(old_schema->schema_read_tso, 100);
    EXPECT_EQ(GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value(), sync_before);
    EXPECT_EQ(GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value(), skip_before + 6);

    auto dm_storage = std::dynamic_pointer_cast<StorageDeltaMerge>(storage);
    auto streams = dm_storage->getStore()
                       ->readRaw(global_ctx, global_ctx.getSettingsRef(), *new_schema->column_defines, 1, true);
    size_t count = 0;
    for (auto & stream : streams)
    {
        stream->readPrefix();
        while (auto block = stream->read())
        {
            for (size_t row = 0; row < block.rows(); ++row)
            {
                EXPECT_EQ((*block.getByName("col1").column)[row].safeGet<Int64>(), 111);
                EXPECT_EQ((*block.getByName("col3").column)[row].safeGet<Int64>(), 333);
                ++count;
            }
        }
        stream->readSuffix();
    }
    EXPECT_EQ(count, 6);
}

TEST_F(SchemaWatermarkBoundaryTest, UncommittedApplyDoesNotSkipHistoricalColumns)
{
    ASSERT_EQ(snapshot()->schema_read_tso, 100);
    auto region = RegionBench::makeRegionForTable(999, table_id, 0, 100);
    for (bool row_v2 : {false, true})
    {
        SCOPED_TRACE(row_v2);
        // A schema sync may invalidate R, so certify it again before each codec.
        applySchema(table_info, 200);
        auto committed = committedRows(historicalRow(table_info, row_v2), 150);
        RegionUncommittedDataList uncommitted;
        uncommitted.getInner().emplace_back(committed.front().pk, UInt8(Region::PutFlag), committed.front().value);
        const auto sync_before = GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value();
        const auto skip_before = GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value();
        const auto covered_before = GET_METRIC(tiflash_schema_watermark_decode_count, type_covered).Value();
        // Spill is still unimplemented. Reaching that error must require the
        // existing schema-sync/forced retry, rather than granting permission.
        EXPECT_THROW(writeRegionDataToStorage(global_ctx, region, uncommitted, Logger::get()), DB::Exception);
        EXPECT_EQ(GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value(), sync_before + 1);
        EXPECT_EQ(GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value(), skip_before);
        EXPECT_EQ(GET_METRIC(tiflash_schema_watermark_decode_count, type_covered).Value(), covered_before);
    }
}

TEST_F(SchemaWatermarkBoundaryTest, SnapshotConversionDoesNotUseApplyPermission)
{
    applySchema(table_info, 200);
    for (bool row_v2 : {false, true})
    {
        auto region = RegionBench::makeRegionForTable(999, table_id, 0, 100);
        auto value = historicalRow(table_info, row_v2);
        // Snapshot conversion keeps the existing schema retry even when the
        // same cached row is covered by the ordinary committed-write watermark.
        auto key = RecordKVFormat::genKey(table_id, 1, 150);
        auto write_value = RecordKVFormat::encodeWriteCfValue(RecordKVFormat::CFModifyFlag::PutFlag, 140);
        const BaseBuffView key_view{key.data(), key.dataSize()};
        const BaseBuffView value_view{write_value.data(), write_value.dataSize()};
        const auto type = WriteCmdType::Put;
        const auto cf = ColumnFamilyType::Write;
        // Keep an ordinary Raft write in cache by delaying its default-CF
        // value until after the immediate flush has failed.
        EXPECT_THROW(
            region->handleWriteRaftCmd({&key_view, &value_view, &type, &cf, 1}, 6, 1, global_ctx.getTMTContext()),
            DB::Exception);
        region->insertFromSnap(
            global_ctx.getTMTContext(),
            "default",
            RecordKVFormat::genKey(table_id, 1, 140),
            TiKVValue::copyFrom(value->getStr()));
        auto cached = ReadRegionCommitCache(region, true);
        ASSERT_TRUE(cached.has_value());
        ASSERT_EQ(cached->size(), 1);
        auto schema = snapshot();
        const auto skip_before = GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value();
        EXPECT_THROW(GenRegionBlockDataWithSchema(region, schema, 0, false, global_ctx.getTMTContext()), DB::Exception);
        EXPECT_EQ(region->writeCFCount(), 1);
        const auto block = GenRegionBlockDataWithSchema(region, schema, 0, true, global_ctx.getTMTContext());
        ASSERT_EQ(block.rows(), 1);
        EXPECT_EQ((*block.getByName("col3").column)[0].safeGet<Int64>(), 333);
        EXPECT_EQ(region->writeCFCount(), 0);
        EXPECT_EQ(GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value(), skip_before);
    }
}

TEST_F(SchemaWatermarkBoundaryTest, StorageReloadRebuildsWatermarkForOlderBacklog)
{
    applySchema(table_info, 200);
    const auto old_schema = snapshot();
    auto rows = committedRows(historicalRow(table_info), 150);
    auto region = RegionBench::makeRegionForTable(999, table_id, 0, 100);
    writeRegionDataToStorage(global_ctx, region, rows, Logger::get());
    storage->flushCache(global_ctx);
    ASSERT_EQ(old_schema->schema_read_tso, 200);
    auto old_storage = storage;
    auto database = global_ctx.getDatabase(storage->getDatabaseName());
    database->shutdown();
    EXPECT_EQ(global_ctx.getTMTContext().getStorages().get(NullspaceID, table_id), nullptr);
    // Use the production metadata loader, rather than just resetting a syncer.
    database->loadTables(global_ctx, nullptr, false);
    storage = mustGetSyncedTable(table_id);
    EXPECT_NE(storage, old_storage);
    EXPECT_EQ(snapshot()->schema_read_tso, 0);
    EXPECT_EQ(
        SchemaReadWatermarkDecision(snapshot()->schema_read_tso, rows).result,
        SchemaReadWatermarkDecision::NoWatermark);
    EXPECT_EQ(old_schema->schema_read_tso, 200);
    EXPECT_EQ(storage->getTableInfo().serialize().find("schema_read_tso"), String::npos);
    applySchema(table_info, 300);
    const auto new_schema = snapshot();
    EXPECT_EQ(new_schema->schema_read_tso, 300);
    EXPECT_EQ(
        SchemaReadWatermarkDecision(new_schema->schema_read_tso, rows).result,
        SchemaReadWatermarkDecision::Covered);
    // Backlog older than both reads can use the freshly established watermark.
    // Write another handle so that reading the store verifies the new apply too.
    rows = committedRows(historicalRow(table_info), 150, 2);
    const auto sync_before = GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value();
    const auto skip_before = GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value();
    writeRegionDataToStorage(global_ctx, region, rows, Logger::get());
    EXPECT_EQ(GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value(), sync_before);
    EXPECT_EQ(GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value(), skip_before + 1);
    auto dm_storage = std::dynamic_pointer_cast<StorageDeltaMerge>(storage);
    auto streams = dm_storage->getStore()
                       ->readRaw(global_ctx, global_ctx.getSettingsRef(), *new_schema->column_defines, 1, true);
    size_t count = 0;
    for (auto & stream : streams)
    {
        stream->readPrefix();
        while (auto block = stream->read())
        {
            for (size_t row = 0; row < block.rows(); ++row)
            {
                EXPECT_EQ((*block.getByName("col1").column)[row].safeGet<Int64>(), 111);
                EXPECT_EQ((*block.getByName("col3").column)[row].safeGet<Int64>(), 333);
                ++count;
            }
        }
        stream->readSuffix();
    }
    EXPECT_EQ(count, 2);
}

TEST_F(SchemaWatermarkBoundaryTest, FullSchemaReloadPreservesWatermarkForOlderBacklog)
{
    applySchema(table_info, 200);
    const auto old_schema = snapshot();
    auto rows = committedRows(historicalRow(table_info), 150);
    resetSchemas();
    refreshSchema();
    ASSERT_EQ(snapshot(), old_schema);
    ASSERT_EQ(snapshot()->schema_read_tso, 200);
    auto region = RegionBench::makeRegionForTable(999, table_id, 0, 100);
    const auto sync_before = GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value();
    const auto skip_before = GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value();
    writeRegionDataToStorage(global_ctx, region, rows, Logger::get());
    EXPECT_EQ(GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value(), sync_before);
    EXPECT_EQ(GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value(), skip_before + 1);
    auto dm_storage = std::dynamic_pointer_cast<StorageDeltaMerge>(storage);
    auto streams = dm_storage->getStore()
                       ->readRaw(global_ctx, global_ctx.getSettingsRef(), *snapshot()->column_defines, 1, true);
    size_t count = 0;
    for (auto & stream : streams)
    {
        stream->readPrefix();
        while (auto block = stream->read())
        {
            for (size_t row = 0; row < block.rows(); ++row)
            {
                EXPECT_EQ((*block.getByName("col1").column)[row].safeGet<Int64>(), 111);
                EXPECT_EQ((*block.getByName("col3").column)[row].safeGet<Int64>(), 333);
                ++count;
            }
        }
        stream->readSuffix();
    }
    EXPECT_EQ(count, 1);
}

TEST_F(SchemaWatermarkBoundaryTest, RegenerateSchemaMapPreservesWatermark)
{
    applySchema(table_info, 200);
    const auto old_schema = snapshot();
    MockTiDB::instance().regenerateSchemaMap();
    refreshSchema();
    EXPECT_EQ(snapshot(), old_schema);
    EXPECT_EQ(snapshot()->schema_read_tso, 200);
    applySchema(table_info, 300);
    EXPECT_EQ(snapshot()->schema_read_tso, 300);
    EXPECT_EQ(old_schema->schema_read_tso, 200);
}

TEST_F(SchemaWatermarkBoundaryTest, CrossDatabaseRenamePreservesPublishedSchemaPair)
{
    const auto old_schema = snapshot();
    const String target_db = "watermark_moved_db";
    const auto target_id = MockTiDB::instance().newDataBase(target_db);
    MockTiDB::instance().renameTableTo(db_name, "t", target_db, "moved");
    refreshSchema();
    EXPECT_EQ(mustGetSyncedTable(table_id), storage);
    EXPECT_EQ(storage->getDatabaseName(), fmt::format("db_{}", target_id));
    EXPECT_EQ(snapshot(), old_schema);
    MockSchemaGetter getter;
    getter.read_tso = 300;
    DatabaseInfoCache databases;
    TableIDMap mapping(Logger::get());
    SchemaBuilder<MockSchemaGetter, SchemaNameMapper> builder(getter, global_ctx, databases, mapping);
    ASSERT_TRUE(builder.applyTable(target_id, table_id, table_id, false));
    EXPECT_EQ(snapshot()->schema_read_tso, 300);
    EXPECT_EQ(old_schema->schema_read_tso, 100);
    EXPECT_EQ(storage->getTableInfo().name, "moved");
}

TEST_F(SchemaWatermarkBoundaryTest, ExchangePartitionPreservesPublishedSchemaPair)
{
    const auto db_id = MockTiDB::instance().getDBIDByName(db_name).second;
    auto cols = ColumnsDescription({{"col1", typeFromString("Int64")}, {"col3", typeFromString("Int64")}});
    const auto logical_id = MockTiDB::instance().newTable(db_name, "p", cols, 10, "");
    const auto partition_id = MockTiDB::instance().newPartition(logical_id, "p0", 10, true);
    // TiDB requires matching column IDs for EXCHANGE PARTITION.
    MockTiDB::instance().getTableByName(db_name, "p")->table_info.columns.back().id = 3;
    refreshSchema();
    refreshTableSchema(logical_id);
    refreshTableSchema(partition_id);
    MockSchemaGetter getter;
    getter.read_tso = 200;
    DatabaseInfoCache databases;
    TableIDMap mapping(Logger::get());
    mapping.emplaceTableID(table_id, db_id);
    mapping.emplaceTableID(logical_id, db_id);
    mapping.emplacePartitionTableID(partition_id, logical_id);
    SchemaBuilder<MockSchemaGetter, SchemaNameMapper> builder(getter, global_ctx, databases, mapping);
    ASSERT_TRUE(builder.applyTable(db_id, table_id, table_id, false));
    ASSERT_TRUE(builder.applyTable(db_id, logical_id, logical_id, false));
    ASSERT_TRUE(builder.applyTable(db_id, logical_id, partition_id, false));
    const auto old_schema = snapshot();
    ASSERT_EQ(old_schema->schema_read_tso, 200);
    auto storage_snapshot = [&](TableID id) {
        const auto current = mustGetSyncedTable(id);
        auto lock = current->lockStructureForShare(getThreadNameAndID());
        return current->getSchemaSnapshotAndBlockForDecoding(lock, false, true).first;
    };
    const auto old_partition_schema = storage_snapshot(partition_id);
    const auto old_logical_schema = storage_snapshot(logical_id);
    EXPECT_EQ(old_partition_schema->schema_read_tso, 200);
    EXPECT_EQ(old_logical_schema->schema_read_tso, 200);

    // Publish the metadata state produced by EXCHANGE PARTITION upstream.
    auto non_partition_info = table_info;
    MockTiDB::instance().dropTable(global_ctx, db_name, "t", false);
    non_partition_info.id = partition_id;
    non_partition_info.name = "exchanged_out";
    MockTiDB::instance().addTable(db_name, std::move(non_partition_info));
    MockTiDB::instance().getTableByName(db_name, "p")->table_info.partition.definitions.front().id = table_id;
    SchemaDiff exchange{};
    exchange.type = SchemaActionType::ExchangeTablePartition;
    exchange.schema_id = db_id;
    exchange.old_schema_id = db_id;
    exchange.old_table_id = table_id;
    exchange.table_id = partition_id;
    AffectedOption affected{};
    affected.schema_id = db_id;
    affected.table_id = logical_id;
    exchange.affected_opts.push_back(affected);
    builder.applyDiff(exchange);
    EXPECT_EQ(mapping.findTableIDInPartitionMap(table_id), logical_id);
    EXPECT_EQ(mapping.findTableIDInDatabaseMap(partition_id), db_id);
    // Exchanging ownership does not change the physical rows or the published
    // schema/read pair. Keep every snapshot until a real schema update occurs.
    EXPECT_EQ(snapshot(), old_schema);
    EXPECT_EQ(storage_snapshot(partition_id), old_partition_schema);
    EXPECT_EQ(storage_snapshot(logical_id), old_logical_schema);
    ASSERT_EQ(snapshot()->schema_read_tso, 200);
    const auto sync_before = GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value();
    const auto skip_before = GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value();
    auto region = RegionBench::makeRegionForTable(999, table_id, 0, 100);
    for (bool row_v2 : {false, true})
    {
        SCOPED_TRACE(row_v2);
        auto rows = committedRows(historicalRow(table_info, row_v2), 150, row_v2 ? 2 : 1);
        writeRegionDataToStorage(global_ctx, region, rows, Logger::get());
    }
    EXPECT_EQ(GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value(), sync_before);
    EXPECT_EQ(GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value(), skip_before + 2);
    // Complete reads publish matching watermarks for normal and partition tables.
    getter.read_tso = 300;
    ASSERT_TRUE(builder.applyTable(db_id, logical_id, table_id, false));
    ASSERT_TRUE(builder.applyTable(db_id, partition_id, partition_id, false));
    ASSERT_TRUE(builder.applyTable(db_id, logical_id, logical_id, false));
    for (auto id : {table_id, partition_id, logical_id})
    {
        const auto current = mustGetSyncedTable(id);
        auto lock = current->lockStructureForShare(getThreadNameAndID());
        EXPECT_EQ(current->getSchemaSnapshotAndBlockForDecoding(lock, false, true).first->schema_read_tso, 300);
    }
    // The original normal table is now a physical partition. Rows beyond the
    // old R but covered by the new read still skip historical extra columns.
    for (bool row_v2 : {false, true})
    {
        SCOPED_TRACE(row_v2);
        auto rows = committedRows(historicalRow(table_info, row_v2), 250, row_v2 ? 4 : 3);
        writeRegionDataToStorage(global_ctx, region, rows, Logger::get());
    }
    EXPECT_EQ(GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value(), sync_before);
    EXPECT_EQ(GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value(), skip_before + 4);
    const auto new_schema = snapshot();
    auto dm_storage = std::dynamic_pointer_cast<StorageDeltaMerge>(storage);
    auto streams = dm_storage->getStore()
                       ->readRaw(global_ctx, global_ctx.getSettingsRef(), *new_schema->column_defines, 1, true);
    size_t count = 0;
    for (auto & stream : streams)
    {
        stream->readPrefix();
        while (auto block = stream->read())
        {
            for (size_t row = 0; row < block.rows(); ++row)
            {
                EXPECT_EQ((*block.getByName("col1").column)[row].safeGet<Int64>(), 111);
                EXPECT_EQ((*block.getByName("col3").column)[row].safeGet<Int64>(), 333);
                ++count;
            }
        }
        stream->readSuffix();
    }
    EXPECT_EQ(count, 4);
    EXPECT_EQ(storage->getTableInfo().belonging_table_id, logical_id);
    EXPECT_EQ(mustGetSyncedTable(partition_id)->getTableInfo().belonging_table_id, InvalidTableID);
    EXPECT_EQ(old_schema->schema_read_tso, 200);
}

TEST_F(SchemaWatermarkBoundaryTest, ConcurrentDDLAndCommittedApplyKeepSchemaPaired)
{
    const auto old_schema = snapshot();
    auto new_info = table_info;
    auto new_column = table_info.columns.back();
    new_column.id = 4;
    new_column.name = "col4";
    new_info.columns.push_back(new_column);
    auto rows = committedRows(historicalRow(new_info), 150);
    auto region = RegionBench::makeRegionForTable(999, table_id, 0, 100);
    auto point = SyncPointCtl::enableInScope("schema_watermark_before_store_update");
    auto ddl = std::async(std::launch::async, [&] { applySchema(new_info, 200); });
    point.waitAndPause();
    EXPECT_EQ(old_schema->schema_read_tso, 100);
    EXPECT_EQ(old_schema->getColId2DefPosMap().count(4), 0);
    EXPECT_EQ(
        SchemaReadWatermarkDecision(old_schema->schema_read_tso, rows).result,
        SchemaReadWatermarkDecision::BeyondWatermark);
    const auto sync_before = GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value();
    const auto skip_before = GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value();
    std::promise<void> apply_started;
    auto apply = std::async(std::launch::async, [&] {
        apply_started.set_value();
        writeRegionDataToStorage(global_ctx, region, rows, Logger::get());
    });
    apply_started.get_future().wait();
    // A delayed request carrying the old schema must not replace the new pair.
    std::promise<void> old_request_started;
    auto delayed_old_request = std::async(std::launch::async, [&] {
        old_request_started.set_value();
        applySchema(table_info, 150);
    });
    old_request_started.get_future().wait();
    point.next();
    ddl.get();
    delayed_old_request.get();
    apply.get();
    auto new_schema = snapshot();
    EXPECT_EQ(old_schema->schema_read_tso, 100);
    EXPECT_EQ(new_schema->schema_read_tso, 200);
    EXPECT_EQ(new_schema->getColId2DefPosMap().count(4), 1);
    EXPECT_GT(new_schema->decoding_schema_epoch, old_schema->decoding_schema_epoch);
    EXPECT_EQ(GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value(), sync_before);
    EXPECT_EQ(GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value(), skip_before + 1);
    auto dm_storage = std::dynamic_pointer_cast<StorageDeltaMerge>(storage);
    auto streams = dm_storage->getStore()
                       ->readRaw(global_ctx, global_ctx.getSettingsRef(), *new_schema->column_defines, 1, true);
    size_t count = 0;
    for (auto & stream : streams)
    {
        stream->readPrefix();
        while (auto block = stream->read())
        {
            for (size_t row = 0; row < block.rows(); ++row)
            {
                EXPECT_EQ((*block.getByName("col1").column)[row].safeGet<Int64>(), 111);
                EXPECT_EQ((*block.getByName("col3").column)[row].safeGet<Int64>(), 333);
                EXPECT_EQ((*block.getByName("col4").column)[row].safeGet<Int64>(), 444);
                ++count;
            }
        }
        stream->readSuffix();
    }
    EXPECT_EQ(count, 1);
}

namespace
{
class WatermarkMetadataPD : public pingcap::pd::MockPDClient
{
public:
    explicit WatermarkMetadataPD(String address_)
        : address(std::move(address_))
    {}

    pdpb::GetRegionResponse getRegionByKey(const std::string &) override
    {
        pdpb::GetRegionResponse response;
        auto * region = response.mutable_region();
        region->set_id(1);
        region->mutable_region_epoch()->set_conf_ver(1);
        region->mutable_region_epoch()->set_version(1);
        auto * peer = region->add_peers();
        peer->set_id(1);
        peer->set_store_id(1);
        *response.mutable_leader() = *peer;
        return response;
    }

    metapb::Store getStore(UInt64 id) override
    {
        metapb::Store store;
        store.set_id(id);
        store.set_address(address);
        return store;
    }

private:
    const String address;
};

class WatermarkMetadataService : public tikvpb::Tikv::Service
{
public:
    static String stringKey(const String & name)
    {
        WriteBufferFromOwnString key;
        key.write("m", 1);
        EncodeBytes(name, key);
        EncodeUInt<UInt64>('s', key);
        return key.releaseStr();
    }

    grpc::Status KvScan(grpc::ServerContext *, const kvrpcpb::ScanRequest *, kvrpcpb::ScanResponse *) override
    {
        return grpc::Status::OK; // Empty keyspace at bootstrap.
    }

    std::function<void(const kvrpcpb::GetRequest &)> after_get;

    static String tableKey(DatabaseID db_id, TableID table_id)
    {
        WriteBufferFromOwnString key;
        key.write("m", 1);
        EncodeBytes(SchemaGetter::getDBKey(db_id), key);
        EncodeUInt<UInt64>('h', key);
        EncodeBytes(SchemaGetter::getTableKey(table_id), key);
        return key.releaseStr();
    }

    void start()
    {
        grpc::ServerBuilder server_builder;
        int port = 0;
        server_builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        server_builder.RegisterService(this);
        server = server_builder.BuildAndStart();
        RUNTIME_CHECK(server);
        // Stop the default mock cluster's workers before replacing its RPC/PD
        // endpoints. This test uses synchronous RPCs only.
        cluster.lock_resolver->stopBgResolve();
        cluster.rpc_client->stop();
        cluster.mpp_prober->stop();
        cluster.thread_pool->stop();
        cluster.pd_client = std::make_shared<WatermarkMetadataPD>(fmt::format("127.0.0.1:{}", port));
        cluster.region_cache = std::make_unique<pingcap::kv::RegionCache>(cluster.pd_client, pingcap::ClusterConfig{});
        cluster.rpc_client = std::make_unique<pingcap::kv::RpcClient>(cluster.pd_client, pingcap::ClusterConfig{});
    }

    ~WatermarkMetadataService() override
    {
        if (server)
        {
            server->Shutdown();
            server->Wait();
        }
    }

    grpc::Status KvGet(grpc::ServerContext *, const kvrpcpb::GetRequest * request, kvrpcpb::GetResponse * response)
        override
    {
        ++snapshot_reads;
        if (const auto it = current.find(request->key()); it != current.end())
            response->set_value(it->second);
        if (after_get)
            after_get(*request);
        return grpc::Status::OK;
    }

    grpc::Status MvccGetByKey(
        grpc::ServerContext *,
        const kvrpcpb::MvccGetByKeyRequest * request,
        kvrpcpb::MvccGetByKeyResponse * response) override
    {
        ++historical_reads;
        if (request->key() != history_key)
            return grpc::Status::OK;
        // Deliberately return out-of-order historical versions. The real
        // TxnStructure::mvccGet must select the newest TableInfo.
        for (auto [tso, value] : {std::pair{10, old_info}, {30, latest_info}, {20, old_info}})
        {
            auto * version = response->mutable_info()->add_values();
            version->set_start_ts(tso);
            version->set_value(value);
        }
        return grpc::Status::OK;
    }

    pingcap::kv::Cluster cluster;
    std::unique_ptr<grpc::Server> server;
    std::map<String, String> current;
    String history_key;
    String old_info;
    String latest_info;
    std::atomic<UInt64> snapshot_reads{0};
    std::atomic<UInt64> historical_reads{0};
};
} // namespace

class NGramBloomLazyPublicationTest
    : public SchemaSyncTest
    , public testing::WithParamInterface<std::tuple<std::optional<NGramSize>, std::optional<NGramSize>, bool, bool>>
{
};

TEST_P(NGramBloomLazyPublicationTest, FirstRegistration)
try
{
    const auto [before, after, partitioned, create_first] = GetParam();
    auto & mock = MockTiDB::instance();
    const auto db = mock.newDataBase("lazy");
    const auto logical = mock.newTable("lazy", "t", ColumnsDescription({{"label", typeFromString("String")}}), 10, "");
    const auto physical = partitioned ? mock.newPartition(logical, "p0", 20, true) : logical;
    auto & info = mock.getTableByName("lazy", "t")->table_info;
    info.replica_info.count = 1;
    WatermarkMetadataService service;
    const auto table_key = service.tableKey(db, logical);
    const auto version_key = service.stringKey("SchemaVersionKey");
    const auto last_diff = service.stringKey("Diff:4");
    auto prepare = [&](int version, SchemaActionType type, std::optional<NGramSize> size) {
        info.tiflash_ngram_bloom.clear();
        if (size)
            info.tiflash_ngram_bloom = {{info.columns.front().id, *size}};
        service.current[table_key] = info.serialize();
        service.current[service.stringKey(SchemaGetter::getSchemaDiffKey(version))] = fmt::format(
            R"({{"version":{},"type":{},"schema_id":{},"table_id":{},"old_schema_id":0,"old_table_id":0}})",
            version,
            static_cast<int>(type),
            db,
            logical);
    };

    std::promise<void> captured;
    std::promise<void> resume;
    std::atomic<bool> block{false};
    std::atomic<UInt64> delayed_tso{0};
    TiDBSchemaSyncer<false, false> syncer(KVClusterPtr(&service.cluster, [](auto *) {}), NullspaceID);
    std::future<bool> create;
    service.after_get = [&](const kvrpcpb::GetRequest & request) {
        const auto & key = request.key();
        if (key == table_key && block.exchange(false))
        {
            // The old snapshot is already in the RPC response, but applyTable has not seen it yet.
            delayed_tso = request.version();
            captured.set_value();
            EXPECT_EQ(resume.get_future().wait_for(std::chrono::seconds(10)), std::future_status::ready);
        }
        else if (key == table_key)
            EXPECT_GT(request.version(), delayed_tso.load());
        if (key == last_diff)
        {
            // Diff 3 skipped the missing storage. Finish creation before cur_version can advance.
            resume.set_value();
            EXPECT_EQ(create.wait_for(std::chrono::seconds(10)), std::future_status::ready);
        }
    };

    // Bootstrap an empty keyspace, then register the mapping without creating the physical storage.
    service.current[version_key] = "1";
    service.current[service.stringKey("Diff:1")] = "1";
    service.start();
    ASSERT_TRUE(syncer.syncSchemas(global_ctx));
    prepare(2, SchemaActionType::CreateTable, before);
    service.current[version_key] = "2";
    ASSERT_TRUE(syncer.syncSchemas(global_ctx));
    ASSERT_FALSE(global_ctx.getTMTContext().getStorages().get(NullspaceID, physical));

    if (create_first)
    {
        ASSERT_TRUE(syncer.syncTableSchema(global_ctx, physical));
    }
    else
    {
        block = true;
        create = std::async(std::launch::async, [&] { return syncer.syncTableSchema(global_ctx, physical); });
        ASSERT_EQ(captured.get_future().wait_for(std::chrono::seconds(10)), std::future_status::ready);
    }
    prepare(3, SchemaActionType::ModifyTiFlashNgramBloom, after);
    prepare(4, SchemaActionType::None, after);
    service.current[version_key] = create_first ? "3" : "4";
    ASSERT_TRUE(syncer.syncSchemas(global_ctx));
    if (!create_first)
        ASSERT_TRUE(create.get());

    const auto expected = info.getNGramBloomColumns();
    for (auto id : {physical, logical})
    {
        auto storage = std::dynamic_pointer_cast<StorageDeltaMerge>(mustGetSyncedTable(id));
        ASSERT_TRUE(storage);
        EXPECT_FALSE(storage->isTombstone());
        EXPECT_EQ(storage->getTableInfo().getNGramBloomColumns(), expected);
        EXPECT_EQ(storage->getStore()->getNGramBloomColumns(), expected);
        EXPECT_EQ(persistedNGramBloomColumns(storage), expected);
        if (!partitioned)
            break;
    }
}
CATCH

INSTANTIATE_TEST_CASE_P(
    ConfigChanges,
    NGramBloomLazyPublicationTest,
    testing::Values(
        std::tuple{NGramSize::Trigram, std::nullopt, true, false},
        std::tuple{std::nullopt, NGramSize::Trigram, true, false},
        std::tuple{NGramSize::Trigram, NGramSize::Bigram, true, false},
        std::tuple{NGramSize::Trigram, std::nullopt, false, false},
        std::tuple{NGramSize::Trigram, std::nullopt, true, true}));

TEST_F(SchemaWatermarkBoundaryTest, HistoricalMVCCFallbackPublishesLatestSchema)
{
    const auto old_schema = snapshot();
    ASSERT_EQ(old_schema->schema_read_tso, 100);
    WatermarkMetadataService service;
    service.old_info = table_info.serialize();
    auto historical_info = table_info;
    auto column = table_info.columns.back();
    column.id = 4;
    column.name = "historical_col4";
    historical_info.columns.push_back(column);
    service.latest_info = historical_info.serialize();
    const auto db_id = MockTiDB::instance().getDBIDByName(db_name).second;
    service.history_key = service.tableKey(db_id, table_id);
    service.start();
    auto & cluster = service.cluster;
    SchemaGetter getter(&cluster, 300, NullspaceID);
    DatabaseInfoCache databases;
    TableIDMap mapping(Logger::get());
    SchemaBuilder<SchemaGetter, SchemaNameMapper> builder(getter, global_ctx, databases, mapping);
    EXPECT_FALSE(builder.applyTable(db_id, table_id, table_id, false));
    EXPECT_EQ(snapshot()->schema_read_tso, 100);
    EXPECT_EQ(service.historical_reads.load(), 0);
    // A delayed historical read cannot replace a newer published schema.
    SchemaGetter older_getter(&cluster, 50, NullspaceID);
    SchemaBuilder<SchemaGetter, SchemaNameMapper> older_builder(older_getter, global_ctx, databases, mapping);
    ASSERT_TRUE(older_builder.applyTable(db_id, table_id, table_id, true));
    EXPECT_EQ(snapshot(), old_schema);
    EXPECT_EQ(snapshot()->getColId2DefPosMap().count(4), 0);
    EXPECT_EQ(service.snapshot_reads.load(), 2);
    EXPECT_EQ(service.historical_reads.load(), 1);
    ASSERT_TRUE(builder.applyTable(db_id, table_id, table_id, true));
    EXPECT_EQ(service.snapshot_reads.load(), 3);
    EXPECT_EQ(service.historical_reads.load(), 2);
    EXPECT_EQ(snapshot()->schema_read_tso, 300);
    EXPECT_EQ(snapshot()->getColId2DefPosMap().count(4), 1);
    EXPECT_EQ(old_schema->schema_read_tso, 100);
    EXPECT_EQ(old_schema->getColId2DefPosMap().count(4), 0);

    const auto schema = snapshot();
    auto region = RegionBench::makeRegionForTable(999, table_id, 0, 100);
    const auto sync_before = GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value();
    const auto skip_before = GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value();
    for (bool row_v2 : {false, true})
    {
        SCOPED_TRACE(row_v2);
        auto rows = committedRows(historicalRow(historical_info, row_v2), 150, row_v2 ? 2 : 1);
        writeRegionDataToStorage(global_ctx, region, rows, Logger::get());
    }
    EXPECT_EQ(GET_METRIC(tiflash_schema_trigger_count, type_raft_decode).Value(), sync_before);
    EXPECT_EQ(GET_METRIC(tiflash_schema_watermark_decode_count, type_skipped_extra_columns).Value(), skip_before + 2);
    auto dm_storage = std::dynamic_pointer_cast<StorageDeltaMerge>(storage);
    auto streams
        = dm_storage->getStore()->readRaw(global_ctx, global_ctx.getSettingsRef(), *schema->column_defines, 1, true);
    size_t count = 0;
    for (auto & stream : streams)
    {
        stream->readPrefix();
        while (auto block = stream->read())
        {
            for (size_t row = 0; row < block.rows(); ++row)
            {
                EXPECT_EQ((*block.getByName("col1").column)[row].safeGet<Int64>(), 111);
                EXPECT_EQ((*block.getByName("col3").column)[row].safeGet<Int64>(), 333);
                EXPECT_EQ((*block.getByName("historical_col4").column)[row].safeGet<Int64>(), 444);
                ++count;
            }
        }
        stream->readSuffix();
    }
    EXPECT_EQ(count, 2);
}

TEST_F(SchemaSyncTest, SchemaDiff)
try
{
    // Note that if we want to add new fields here, please firstly check if it is present.
    // Otherwise it will break when doing upgrading test.
    SchemaDiff diff;
    std::string data = "{\"version\":40,\"type\":31,\"schema_id\":69,\"table_id\":71,\"old_table_id\":0,\"old_schema_"
                       "id\":0,\"affected_options\":null}";
    ASSERT_NO_THROW(diff.deserialize(data));

    const auto assert_action = [](const Int32 action, const SchemaActionType expected_action) {
        SchemaDiff action_diff;
        const auto action_data = fmt::format(
            "{{\"version\":40,\"type\":{},\"schema_id\":69,\"table_id\":71,\"old_table_id\":70,\"old_schema_id\":0,"
            "\"affected_options\":null}}",
            action);
        ASSERT_NO_THROW(action_diff.deserialize(action_data));
        ASSERT_EQ(action_diff.type, expected_action);
    };
    assert_action(85, SchemaActionType::ActionCreateMaterializedViewLog);
    assert_action(86, SchemaActionType::ActionCreateMaterializedView);
    assert_action(87, SchemaActionType::ActionDropMaterializedViewLog);
    assert_action(88, SchemaActionType::ActionDropMaterializedView);
    assert_action(89, SchemaActionType::ActionAlterMaterializedViewRefresh);
    assert_action(90, SchemaActionType::ActionAlterMaterializedViewLogPurge);
    assert_action(91, SchemaActionType::ActionAlterMaterializedViewAttributes);
    assert_action(92, SchemaActionType::ActionMViewRefreshOutOfPlaceCutover);
    assert_action(93, SchemaActionType::ActionCreateMaterializedViewShadow);
    assert_action(94, SchemaActionType::ActionDropMaterializedViewShadow);
    assert_action(95, SchemaActionType::ActionAlterTableAffinityPolicy);
    assert_action(96, SchemaActionType::ActionRecalculateStorageClassInterval);
    assert_action(97, SchemaActionType::ModifyTiFlashNgramBloom);
}
CATCH

TEST_F(SchemaSyncTest, MaterializedViewShadowDDL)
try
{
    auto pd_client = global_ctx.getTMTContext().getPDClient();
    const String db_name = "mock_db";
    const String mv_name = "mv";
    const String shadow_name = "__mv_shadow";
    MockTiDB::instance().newDataBase(db_name);

    const auto columns = ColumnsDescription({{"a", typeFromString("Int64")}});
    const auto old_mv_id = MockTiDB::instance().newTable(db_name, mv_name, columns, pd_client->getTS(), "");
    const auto shadow_id = MockTiDB::instance().newTable(db_name, shadow_name, columns, pd_client->getTS(), "");
    const auto cleanup_shadow_id
        = MockTiDB::instance().newTable(db_name, "__mv_shadow_cleanup", columns, pd_client->getTS(), "");
    const auto [db_exists, database_id] = MockTiDB::instance().getDBIDByName(db_name);
    ASSERT_TRUE(db_exists);

    refreshSchema();
    refreshTableSchema(old_mv_id);
    refreshTableSchema(shadow_id);
    refreshTableSchema(cleanup_shadow_id);

    MockSchemaGetter getter;
    DatabaseInfoCache databases;
    TableIDMap table_id_map(Logger::get("MaterializedViewShadowDDL"));
    SchemaBuilder<MockSchemaGetter, SchemaNameMapper> builder(getter, global_ctx, databases, table_id_map);

    builder.applyDiff(SchemaDiff{
        .type = SchemaActionType::ActionCreateMaterializedViewShadow,
        .schema_id = database_id,
        .table_id = shadow_id,
    });
    ASSERT_EQ(table_id_map.findTableIDInDatabaseMap(shadow_id), database_id);

    builder.applyDiff(SchemaDiff{
        .type = SchemaActionType::ActionDropMaterializedViewShadow,
        .schema_id = database_id,
        .table_id = cleanup_shadow_id,
    });
    ASSERT_TRUE(mustGetSyncedTable(cleanup_shadow_id)->isTombstone());

    auto shadow_table = MockTiDB::instance().getTableByName(db_name, shadow_name);
    shadow_table->table_info.name = mv_name;
    SCOPE_EXIT({ shadow_table->table_info.name = shadow_name; });
    builder.applyDiff(SchemaDiff{
        .type = SchemaActionType::ActionMViewRefreshOutOfPlaceCutover,
        .schema_id = database_id,
        .table_id = shadow_id,
        .old_table_id = old_mv_id,
    });

    ASSERT_TRUE(mustGetSyncedTable(old_mv_id)->isTombstone());
    ASSERT_FALSE(mustGetSyncedTable(shadow_id)->isTombstone());
    ASSERT_EQ(mustGetSyncedTable(shadow_id)->getTableInfo().name, mv_name);
}
CATCH

TEST_F(SchemaSyncTest, MViewRefreshOutOfPlaceMLogSchemaDiffs)
try
{
    auto pdClient = global_ctx.getTMTContext().getPDClient();
    const auto columns = ColumnsDescription({{"a", typeFromString("Int64")}});

    for (bool oldMLogHasStorage : {true, false})
    {
        SCOPED_TRACE(oldMLogHasStorage);
        const String dbName = fmt::format("mock_mv_cutover_{}", oldMLogHasStorage);
        MockTiDB::instance().newDataBase(dbName);
        const auto [dbExists, dbId] = MockTiDB::instance().getDBIDByName(dbName);
        ASSERT_TRUE(dbExists);

        MockSchemaGetter getter;
        DatabaseInfoCache databases;
        TableIDMap tableIdMap(Logger::get("SchemaSyncTest"));
        SchemaBuilder<MockSchemaGetter, SchemaNameMapper> builder(getter, global_ctx, databases, tableIdMap);
        const auto createTable = [&](const String & tableName) {
            const auto tableId = MockTiDB::instance().newTable(dbName, tableName, columns, pdClient->getTS(), "");
            SchemaDiff createDiff{};
            createDiff.type = SchemaActionType::CreateTable;
            createDiff.schema_id = dbId;
            createDiff.table_id = tableId;
            builder.applyDiff(createDiff);
            return tableId;
        };

        const auto oldMVId = createTable("mv");
        const auto shadowId = createTable("__mv_shadow");
        const auto oldMLogId = createTable("$mlog$mv");
        const auto baseId = createTable("base");
        const auto inputMLogId = createTable("$mlog$base");
        const auto childId = createTable("child_mv");
        const std::vector<TableID> metadataOnlyIds{baseId, inputMLogId, childId};
        for (auto tableId : {oldMVId, shadowId, baseId, inputMLogId, childId})
            ASSERT_TRUE(builder.applyTable(dbId, tableId, tableId, true));
        if (oldMLogHasStorage)
            ASSERT_TRUE(builder.applyTable(dbId, oldMLogId, oldMLogId, true));

        MockTiDB::instance().dropTable(global_ctx, dbName, "mv", /*drop_regions=*/false);
        MockTiDB::instance().renameTable(dbName, "__mv_shadow", "mv");
        MockTiDB::instance().dropTable(global_ctx, dbName, "$mlog$mv", /*drop_regions=*/false);
        const auto newMLogId = MockTiDB::instance().newTable(dbName, "$mlog$mv", columns, pdClient->getTS(), "");
        ASSERT_FALSE(tableIdMap.tableIDInDatabaseIdMap(newMLogId));

        SchemaDiff cutoverDiff{};
        cutoverDiff.type = SchemaActionType::ActionMViewRefreshOutOfPlaceCutover;
        cutoverDiff.schema_id = dbId;
        cutoverDiff.table_id = shadowId;
        cutoverDiff.old_table_id = oldMVId;
        // The MLog replacement is mixed with metadata-only updates for upstream tables and direct children.
        for (const auto & [oldId, newId] : std::vector<std::pair<TableID, TableID>>{
                 {baseId, baseId},
                 {oldMLogId, newMLogId},
                 {inputMLogId, inputMLogId},
                 {childId, childId}})
        {
            AffectedOption option{};
            option.schema_id = dbId;
            option.old_schema_id = dbId;
            option.table_id = newId;
            option.old_table_id = oldId;
            cutoverDiff.affected_opts.push_back(option);
        }
        builder.applyDiff(cutoverDiff);

        ASSERT_TRUE(mustGetSyncedTable(oldMVId)->isTombstone());
        ASSERT_FALSE(mustGetSyncedTable(shadowId)->isTombstone());
        ASSERT_EQ(mustGetSyncedTable(shadowId)->getTableInfo().name, "mv");
        for (auto tableId : metadataOnlyIds)
            ASSERT_FALSE(mustGetSyncedTable(tableId)->isTombstone());
        // Keep the retired ID mapping for late Raft commands until the tombstoned storage is GC-ed.
        ASSERT_TRUE(tableIdMap.tableIDInDatabaseIdMap(oldMLogId));
        if (oldMLogHasStorage)
            EXPECT_TRUE(mustGetSyncedTable(oldMLogId)->isTombstone());
        else
            EXPECT_EQ(global_ctx.getTMTContext().getStorages().get(NullspaceID, oldMLogId), nullptr);

        ASSERT_EQ(tableIdMap.findTableIDInDatabaseMap(newMLogId), dbId);
        // A non-partitioned MLog is materialized lazily after its new ID has been registered.
        ASSERT_EQ(global_ctx.getTMTContext().getStorages().get(NullspaceID, newMLogId), nullptr);
        ASSERT_TRUE(builder.applyTable(dbId, newMLogId, newMLogId, true));
        ASSERT_FALSE(mustGetSyncedTable(newMLogId)->isTombstone());
        ASSERT_EQ(mustGetSyncedTable(newMLogId)->getTableInfo().name, "$mlog$mv");
    }
}
CATCH

TEST_F(SchemaSyncTest, CreateMaterializedViewRollbackSchemaDiffs)
try
{
    auto pd_client = global_ctx.getTMTContext().getPDClient();

    const String db_name = "mock_db";
    MockTiDB::instance().newDataBase(db_name);

    auto cols = ColumnsDescription({
        {"col1", typeFromString("String")},
        {"col2", typeFromString("Int64")},
    });
    auto [db_exists, db_id] = MockTiDB::instance().getDBIDByName(db_name);
    ASSERT_TRUE(db_exists);

    MockSchemaGetter getter;
    DatabaseInfoCache databases;
    TableIDMap table_id_map(Logger::get("SchemaSyncTest"));
    SchemaBuilder<MockSchemaGetter, SchemaNameMapper> builder(getter, global_ctx, databases, table_id_map);

    const std::vector<std::pair<String, SchemaActionType>> create_actions{
        {"mv_rollback", SchemaActionType::ActionCreateMaterializedView},
        {"mlog_rollback", SchemaActionType::ActionCreateMaterializedViewLog},
    };
    for (const auto & [table_name, create_action] : create_actions)
    {
        const auto table_id = MockTiDB::instance().newTable(db_name, table_name, cols, pd_client->getTS(), "");

        SchemaDiff create_diff;
        create_diff.type = create_action;
        create_diff.schema_id = db_id;
        create_diff.table_id = table_id;
        builder.applyDiff(create_diff);

        ASSERT_TRUE(table_id_map.tableIDInDatabaseIdMap(table_id));
        ASSERT_TRUE(builder.applyTable(db_id, table_id, table_id, true));
        ASSERT_FALSE(mustGetSyncedTable(table_id)->isTombstone());

        // TiDB may reload MV metadata in phase 2 using table_id == old_table_id;
        // this remains a create/update diff, not the rollback encoding.
        SchemaDiff reload_diff;
        reload_diff.type = create_action;
        reload_diff.schema_id = db_id;
        reload_diff.table_id = table_id;
        reload_diff.old_table_id = table_id;
        builder.applyDiff(reload_diff);
        ASSERT_FALSE(mustGetSyncedTable(table_id)->isTombstone());

        // Simulate TiDB removing the just-created metadata as part of DDL rollback.
        MockTiDB::instance().dropTable(global_ctx, db_name, table_name, /*drop_regions=*/false);

        SchemaDiff rollback_diff;
        rollback_diff.type = create_action;
        rollback_diff.schema_id = db_id;
        rollback_diff.table_id = 0;
        rollback_diff.old_table_id = table_id;
        builder.applyDiff(rollback_diff);

        ASSERT_TRUE(mustGetSyncedTable(table_id)->isTombstone()) << table_name;
    }
}
CATCH

TEST_F(SchemaSyncTest, RenameTables)
try
{
    auto pd_client = global_ctx.getTMTContext().getPDClient();

    const String db_name = "mock_db";
    MockTiDB::instance().newDataBase(db_name);

    auto cols = ColumnsDescription({
        {"col1", typeFromString(DataTypeString::getDefaultName())},
        {"col2", typeFromString("Int64")},
    });
    // table_name, cols, pk_name
    std::vector<std::tuple<String, ColumnsDescription, String>> tables{
        {"t1", cols, ""},
        {"t2", cols, ""},
    };
    auto table_ids = MockTiDB::instance().newTables(db_name, tables, pd_client->getTS());

    refreshSchema();

    for (auto table_id : table_ids)
    {
        refreshTableSchema(table_id);
    }

    TableID t1_id = mustGetSyncedTableByName(db_name, "t1")->getTableInfo().id;
    TableID t2_id = mustGetSyncedTableByName(db_name, "t2")->getTableInfo().id;

    // database_name, table_name, new_table_name
    std::vector<std::tuple<String, String, String>> table_rename_map{
        {db_name, "t1", "r1"},
        {db_name, "t2", "r2"},
    };
    MockTiDB::instance().renameTables(table_rename_map);

    refreshSchema();

    ASSERT_EQ(mustGetSyncedTable(t1_id)->getTableInfo().name, "r1");
    ASSERT_EQ(mustGetSyncedTable(t2_id)->getTableInfo().name, "r2");
}
CATCH

TEST_F(SchemaSyncTest, PhysicalDropTable)
try
{
    auto pd_client = global_ctx.getTMTContext().getPDClient();
    const String db_name = "mock_db";
    MockTiDB::instance().newDataBase(db_name);

    auto cols = ColumnsDescription({
        {"col1", typeFromString(DataTypeString::getDefaultName())},
        {"col2", typeFromString("Int64")},
    });
    // table_name, cols, pk_name
    std::vector<std::tuple<String, ColumnsDescription, String>> tables{
        {"t1", cols, ""},
        {"t2", cols, ""},
    };
    auto table_ids = MockTiDB::instance().newTables(db_name, tables, pd_client->getTS());

    refreshSchema();
    for (auto table_id : table_ids)
    {
        refreshTableSchema(table_id);
    }

    mustGetSyncedTableByName(db_name, "t1");
    mustGetSyncedTableByName(db_name, "t2");

    MockTiDB::instance().dropTable(global_ctx, db_name, "t1", true);

    refreshSchema();
    for (auto table_id : table_ids)
    {
        refreshTableSchema(table_id);
    }

    // Create a temporary context with ddl sync task disabled
    auto ctx = DB::tests::TiFlashTestEnv::getContext();
    ctx->getSettingsRef().ddl_sync_interval_seconds = 0;
    auto sync_service = std::make_shared<SchemaSyncService>(*ctx);
    sync_service->shutdown(); // shutdown the background tasks

    // run gc with safepoint == 0, will be skip
    ASSERT_FALSE(sync_service->gc(0, NullspaceID));
    ASSERT_TRUE(sync_service->gc(10000000, NullspaceID));
    // run gc with the same safepoint, will be skip
    ASSERT_FALSE(sync_service->gc(10000000, NullspaceID));
    // run gc for another keyspace with same safepoint, will be executed
    ASSERT_TRUE(sync_service->gc(10000000, 1024));
    // run gc with changed safepoint
    ASSERT_TRUE(sync_service->gc(20000000, 1024));
    // run gc with the same safepoint
    ASSERT_FALSE(sync_service->gc(20000000, 1024));
}
CATCH

TEST_F(SchemaSyncTest, PhysicalDropTableMeetsUnRemovedRegions)
try
{
    auto pd_client = global_ctx.getTMTContext().getPDClient();

    const String db_name = "mock_db";
    MockTiDB::instance().newDataBase(db_name);

    auto cols = ColumnsDescription({
        {"col1", typeFromString(DataTypeString::getDefaultName())},
        {"col2", typeFromString("Int64")},
    });
    // table_name, cols, pk_name
    std::vector<std::tuple<String, ColumnsDescription, String>> tables{
        {"t1", cols, ""},
    };
    auto table_ids = MockTiDB::instance().newTables(db_name, tables, pd_client->getTS());

    refreshSchema();
    for (auto table_id : table_ids)
    {
        refreshTableSchema(table_id);
    }

    mustGetSyncedTableByName(db_name, "t1");

    MockTiDB::instance().dropTable(global_ctx, db_name, "t1", true);

    refreshSchema();
    for (auto table_id : table_ids)
    {
        refreshTableSchema(table_id);
    }

    // prevent the storage instance from being physically removed
    FailPointHelper::enableFailPoint(
        FailPoints::force_set_num_regions_for_table,
        std::vector<RegionID>{1001, 1002, 1003});
    SCOPE_EXIT({ FailPointHelper::disableFailPoint(FailPoints::force_set_num_regions_for_table); });

    // Create a temporary context with ddl sync task disabled
    auto ctx = DB::tests::TiFlashTestEnv::getContext();
    ctx->getSettingsRef().ddl_sync_interval_seconds = 0;
    auto sync_service = std::make_shared<SchemaSyncService>(*ctx);
    sync_service->shutdown(); // shutdown the background tasks

    {
        // ensure gc_safe_point cache is empty
        auto last_gc_safe_point = lastGcSafePoint(sync_service, NullspaceID);
        ASSERT_FALSE(last_gc_safe_point.has_value());
    }

    // Run GC, but the table is not physically dropped because `force_set_num_regions_for_table`
    ASSERT_FALSE(sync_service->gc(std::numeric_limits<UInt64>::max(), NullspaceID));
    {
        // gc_safe_point cache is not updated
        auto last_gc_safe_point = lastGcSafePoint(sync_service, NullspaceID);
        ASSERT_FALSE(last_gc_safe_point.has_value());
    }

    // ensure the table is not physically dropped
    size_t num_remain_tables = 0;
    for (auto table_id : table_ids)
    {
        auto storage = global_ctx.getTMTContext().getStorages().get(NullspaceID, table_id);
        ASSERT_TRUE(storage->isTombstone());
        ++num_remain_tables;
    }
    ASSERT_EQ(num_remain_tables, 1);
}
CATCH

TEST_F(SchemaSyncTest, SyncDroppedTableSchemaAfterDropBeforeStorageCreated)
try
{
    // Mock the case that:
    // 1. create table and add tiflash replica
    // 2. drop table
    // 3. raft command is sync to tiflash after the table is dropped

    auto pd_client = global_ctx.getTMTContext().getPDClient();

    const String db_name = "mock_db";
    MockTiDB::instance().newDataBase(db_name);
    refreshSchema();

    auto cols = ColumnsDescription({
        {"a", typeFromString("Int32")},
        {"b", typeFromString("Decimal(5,2)")},
        {"c", typeFromString("Nullable(String)")},
        {"d", typeFromString("Nullable(Int32)")},
    });
    auto table_id = MockTiDB::instance().newTable(db_name, "t4", cols, pd_client->getTS(), "a");

    // Mimic `__refresh_schemas()` after CREATE TABLE / SET TiFlash replica. For a non-partition table,
    // this only registers table_id mapping; it does not create the StorageDeltaMerge instance yet.
    refreshSchema();
    ASSERT_EQ(global_ctx.getTMTContext().getStorages().get(NullspaceID, table_id), nullptr);

    auto dropped_table_info = MockTiDB::instance().getTableInfoByID(table_id);
    ASSERT_NE(dropped_table_info, nullptr);
    dropped_table_info->state = TiDB::StateDeleteOnly;
    FailPointHelper::enableFailPoint(FailPoints::force_get_dropped_table_info_in_schema_sync, dropped_table_info);
    SCOPE_EXIT({ FailPointHelper::disableFailPoint(FailPoints::force_get_dropped_table_info_in_schema_sync); });

    // Mimic DROP TABLE before a raft command creates local storage. The failpoint above injects the
    // dropped table info for the later table-level schema sync, matching the real MVCC path.
    MockTiDB::instance().dropTable(global_ctx, db_name, "t4", /*drop_regions=*/false);

    // Mimic `__refresh_schemas()` after DROP TABLE. Since the local storage does not exist yet,
    // applyDropTable should ignore the diff and still leave no local storage.
    refreshSchema();
    ASSERT_EQ(global_ctx.getTMTContext().getStorages().get(NullspaceID, table_id), nullptr);

    // Mimic a raft command arriving after DROP TABLE. The first non-MVCC table lookup fails, then
    // syncTableSchema retries with the injected dropped table info and creates a tombstone storage.
    refreshTableSchema(table_id);

    auto storage = mustGetSyncedTable(table_id);
    ASSERT_TRUE(storage->isTombstone());
    ASSERT_GT(storage->getTombstone(), 0);
    ASSERT_EQ(storage->getTableInfo().name, "t4");
}
CATCH

TEST_F(SchemaSyncTest, RenamePartitionTable)
try
{
    auto pd_client = global_ctx.getTMTContext().getPDClient();

    const String db_name = "mock_db";
    const String tbl_name = "mock_part_tbl";

    auto cols = ColumnsDescription({
        {"col1", typeFromString(DataTypeString::getDefaultName())},
        {"col2", typeFromString("Int64")},
    });

    MockTiDB::instance().newDataBase(db_name);
    auto logical_table_id = MockTiDB::instance().newTable(db_name, tbl_name, cols, pd_client->getTS(), "");
    auto part1_id
        = MockTiDB::instance().newPartition(logical_table_id, "red", pd_client->getTS(), /*is_add_part*/ true);
    auto part2_id
        = MockTiDB::instance().newPartition(logical_table_id, "blue", pd_client->getTS(), /*is_add_part*/ true);

    // TODO: write some data


    refreshSchema();
    refreshTableSchema(logical_table_id);
    refreshTableSchema(part1_id);
    refreshTableSchema(part2_id);

    // check partition table are created
    // TODO: read from partition table
    {
        auto logical_tbl = mustGetSyncedTable(logical_table_id);
        ASSERT_EQ(logical_tbl->getTableInfo().name, tbl_name);
        auto part1_tbl = mustGetSyncedTable(part1_id);
        ASSERT_EQ(part1_tbl->getTableInfo().name, fmt::format("t_{}", part1_id));
        auto part2_tbl = mustGetSyncedTable(part2_id);
        ASSERT_EQ(part2_tbl->getTableInfo().name, fmt::format("t_{}", part2_id));
    }

    const String new_tbl_name = "mock_part_tbl_renamed";
    MockTiDB::instance().renameTable(db_name, tbl_name, new_tbl_name);
    refreshSchema();

    // check partition table are renamed
    // TODO: read from renamed partition table
    {
        auto logical_tbl = mustGetSyncedTable(logical_table_id);
        ASSERT_EQ(logical_tbl->getTableInfo().name, new_tbl_name);
        auto part1_tbl = mustGetSyncedTable(part1_id);
        ASSERT_EQ(part1_tbl->getTableInfo().name, fmt::format("t_{}", part1_id));
        auto part2_tbl = mustGetSyncedTable(part2_id);
        ASSERT_EQ(part2_tbl->getTableInfo().name, fmt::format("t_{}", part2_id));
    }
}
CATCH

TEST_F(SchemaSyncTest, RenamePartitionTableAcrossDatabase)
try
{
    auto pd_client = global_ctx.getTMTContext().getPDClient();

    const String db_name = "mock_db";
    const String new_db_name = "mock_new_db";
    const String tbl_name = "mock_part_tbl";

    auto cols = ColumnsDescription({
        {"col1", typeFromString(DataTypeString::getDefaultName())},
        {"col2", typeFromString("Int64")},
    });

    MockTiDB::instance().newDataBase(db_name);
    MockTiDB::instance().newDataBase(new_db_name);

    auto [logical_table_id, physical_table_ids] = MockTiDB::instance().newPartitionTable( //
        db_name,
        tbl_name,
        cols,
        pd_client->getTS(),
        "",
        {"red", "blue", "yellow"});

    ASSERT_EQ(physical_table_ids.size(), 3);

    refreshSchema();
    refreshTableSchema(logical_table_id);
    refreshTableSchema(physical_table_ids[0]);
    // refreshTableSchema(physical_table_ids[1]); // mock that physical_table[1] have no data neither read
    refreshTableSchema(physical_table_ids[2]);

    // check partition table are created
    {
        auto logical_tbl = mustGetSyncedTable(logical_table_id);
        ASSERT_EQ(logical_tbl->getTableInfo().name, tbl_name);
        auto part0_tbl = mustGetSyncedTable(physical_table_ids[0]);
        auto part2_tbl = mustGetSyncedTable(physical_table_ids[2]);

        // physical_table[1] is not created
        auto db = getTiFlashDatabase(db_name);
        ASSERT_NE(db, nullptr);
        EXPECT_TRUE(db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[0])));
        EXPECT_FALSE(db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[1])));
        EXPECT_TRUE(db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[2])));
    }

    // Rename the partition table across database
    const String new_tbl_name = "mock_part_tbl_renamed";
    MockTiDB::instance().renameTableTo(db_name, tbl_name, new_db_name, new_tbl_name);
    refreshSchema();

    {
        auto logical_tbl = mustGetSyncedTable(logical_table_id);
        ASSERT_EQ(logical_tbl->getTableInfo().name, new_tbl_name);
        auto part1_tbl = mustGetSyncedTable(physical_table_ids[0]);
        auto part2_tbl = mustGetSyncedTable(physical_table_ids[2]);
    }
    {
        // All partitions are not exist in the old database
        auto db = getTiFlashDatabase(db_name);
        ASSERT_NE(db, nullptr);
        EXPECT_FALSE(db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[0])));
        EXPECT_FALSE(db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[1])));
        EXPECT_FALSE(db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[2])));

        // All partitions should be rename to the new database
        auto new_db = getTiFlashDatabase(new_db_name);
        ASSERT_NE(new_db, nullptr);
        EXPECT_TRUE(new_db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[0])));
        // physical_table[1] still not created
        EXPECT_FALSE(new_db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[1])));
        EXPECT_TRUE(new_db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[2])));
    }

    {
        // Mock that new data write into physical_table[1], it should be created under the new_database
        refreshTableSchema(physical_table_ids[1]);

        // All partitions should belong to the new database
        auto new_db = getTiFlashDatabase(new_db_name);
        ASSERT_NE(new_db, nullptr);
        EXPECT_TRUE(new_db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[0])));
        // physical_table[1] now is created
        EXPECT_TRUE(new_db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[1])));
        EXPECT_TRUE(new_db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[2])));

        auto db = getTiFlashDatabase(db_name);
        ASSERT_NE(db, nullptr);
        EXPECT_FALSE(db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[0])));
        EXPECT_FALSE(db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[1])));
        EXPECT_FALSE(db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[2])));
    }
}
CATCH

TEST_F(SchemaSyncTest, RenamePartitionTableAcrossDatabaseWithRestart)
try
{
    auto pd_client = global_ctx.getTMTContext().getPDClient();

    const String db_name = "mock_db";
    const String new_db_name = "mock_new_db";
    const String tbl_name = "mock_part_tbl";

    auto cols = ColumnsDescription({
        {"col1", typeFromString(DataTypeString::getDefaultName())},
        {"col2", typeFromString("Int64")},
    });

    MockTiDB::instance().newDataBase(db_name);
    MockTiDB::instance().newDataBase(new_db_name);

    auto [logical_table_id, physical_table_ids] = MockTiDB::instance().newPartitionTable( //
        db_name,
        tbl_name,
        cols,
        pd_client->getTS(),
        "",
        {"red", "blue", "yellow"});

    ASSERT_EQ(physical_table_ids.size(), 3);

    refreshSchema();
    refreshTableSchema(logical_table_id);
    refreshTableSchema(physical_table_ids[0]);
    // refreshTableSchema(physical_table_ids[1]); // mock that physical_table[1] have no data neither read
    refreshTableSchema(physical_table_ids[2]);

    // check partition table are created
    {
        auto logical_tbl = mustGetSyncedTable(logical_table_id);
        ASSERT_EQ(logical_tbl->getTableInfo().name, tbl_name);
        auto part0_tbl = mustGetSyncedTable(physical_table_ids[0]);
        auto part2_tbl = mustGetSyncedTable(physical_table_ids[2]);

        // physical_table[1] is not created
        auto db = getTiFlashDatabase(db_name);
        ASSERT_NE(db, nullptr);
        EXPECT_TRUE(db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[0])));
        EXPECT_FALSE(db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[1])));
        EXPECT_TRUE(db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[2])));
    }

    // mock failures happen when renaming partitions of a partitioned table
    FailPointHelper::enableRandomFailPoint(FailPoints::random_ddl_fail_when_rename_partitions, 0.5);
    SCOPE_EXIT({ FailPointHelper::disableFailPoint(FailPoints::random_ddl_fail_when_rename_partitions); });

    // Rename the partition table across database
    const String new_tbl_name = "mock_part_tbl_renamed";
    MockTiDB::instance().renameTableTo(db_name, tbl_name, new_db_name, new_tbl_name);
    refreshSchema();

    Strings not_renamed_tbls;
    {
        // All partitions should belong to the new database
        auto new_db = getTiFlashDatabase(new_db_name);
        ASSERT_NE(new_db, nullptr);
        for (const auto & tbl : Strings{
                 fmt::format("t_{}", physical_table_ids[0]),
                 fmt::format("t_{}", physical_table_ids[2]),
             })
        {
            if (!new_db->isTableExist(global_ctx, tbl))
                not_renamed_tbls.push_back(tbl);
        }
    }
    LOG_WARNING(
        Logger::get(),
        "mock that these partitions are not renamed before restart, not_renamed_tables={}",
        not_renamed_tbls);

    if (!not_renamed_tbls.empty())
    {
        // mock that tiflash restart and run the fix logic
        resetSchemas();
        refreshSchema();
    }

    {
        auto logical_tbl = mustGetSyncedTable(logical_table_id);
        ASSERT_EQ(logical_tbl->getTableInfo().name, new_tbl_name);
        auto part1_tbl = mustGetSyncedTable(physical_table_ids[0]);
        auto part2_tbl = mustGetSyncedTable(physical_table_ids[2]);
    }
    {
        // All partitions are not exist in the old database
        auto db = getTiFlashDatabase(db_name);
        ASSERT_NE(db, nullptr);
        EXPECT_FALSE(db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[0])));
        EXPECT_FALSE(db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[1])));
        EXPECT_FALSE(db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[2])));

        // All partitions should be rename to the new database
        auto new_db = getTiFlashDatabase(new_db_name);
        ASSERT_NE(new_db, nullptr);
        EXPECT_TRUE(new_db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[0])));
        // physical_table[1] still not created
        EXPECT_FALSE(new_db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[1])));
        EXPECT_TRUE(new_db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[2])));
    }

    {
        // Mock that new data write into physical_table[1], it should be created under the new_database
        refreshTableSchema(physical_table_ids[1]);

        // All partitions should belong to the new database
        auto new_db = getTiFlashDatabase(new_db_name);
        ASSERT_NE(new_db, nullptr);
        EXPECT_TRUE(new_db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[0])));
        // physical_table[1] now is created
        EXPECT_TRUE(new_db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[1])));
        EXPECT_TRUE(new_db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[2])));

        auto db = getTiFlashDatabase(db_name);
        ASSERT_NE(db, nullptr);
        EXPECT_FALSE(db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[0])));
        EXPECT_FALSE(db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[1])));
        EXPECT_FALSE(db->isTableExist(global_ctx, fmt::format("t_{}", physical_table_ids[2])));
    }
}
CATCH

TEST_F(SchemaSyncTest, PartitionTableRestart)
try
{
    auto pd_client = global_ctx.getTMTContext().getPDClient();

    const String db_name = "mock_db";
    const String tbl_name = "mock_part_tbl";

    auto cols = ColumnsDescription({
        {"col_1", typeFromString(DataTypeString::getDefaultName())},
        {"col_2", typeFromString("Int64")},
    });

    auto db_id = MockTiDB::instance().newDataBase(db_name);
    auto logical_table_id = MockTiDB::instance().newTable(db_name, tbl_name, cols, pd_client->getTS(), "");
    auto part1_id
        = MockTiDB::instance().newPartition(logical_table_id, "red", pd_client->getTS(), /*is_add_part*/ true);
    auto part2_id
        = MockTiDB::instance().newPartition(logical_table_id, "green", pd_client->getTS(), /*is_add_part*/ true);
    auto part3_id
        = MockTiDB::instance().newPartition(logical_table_id, "blue", pd_client->getTS(), /*is_add_part*/ true);

    refreshSchema();
    refreshTableSchema(logical_table_id);
    refreshTableSchema(part1_id);
    refreshTableSchema(part2_id);
    refreshTableSchema(part3_id);
    {
        mustGetSyncedTable(part1_id);
        mustGetSyncedTable(part2_id);
        mustGetSyncedTable(part3_id);
        mustGetSyncedTable(logical_table_id);
    }

    // schema syncer guarantees logical table creation at last, so there won't be cases
    // that logical table exists whereas physical table not.
    // mock that part3 and logical table is not created before restart
    {
        mustDropSyncedTable(fmt::format("db_{}", db_id), fmt::format("t_{}", part3_id));
        mustDropSyncedTable(fmt::format("db_{}", db_id), fmt::format("t_{}", logical_table_id));
    }

    resetSchemas();

    // add column
    MockTiDB::instance()
        .addColumnToTable(db_name, tbl_name, NameAndTypePair{"col_3", typeFromString("Nullable(Int8)")}, Field{});
    const String new_tbl_name = "mock_part_tbl_1";
    MockTiDB::instance().renameTable(db_name, tbl_name, new_tbl_name);
    refreshSchema();
    refreshTableSchema(logical_table_id);
    refreshTableSchema(part1_id);
    refreshTableSchema(part2_id);
    refreshTableSchema(part3_id);

    {
        auto part1_tbl = mustGetSyncedTable(part1_id);
        ASSERT_EQ(part1_tbl->getTableInfo().name, fmt::format("t_{}", part1_id));
        auto part2_tbl = mustGetSyncedTable(part2_id);
        ASSERT_EQ(part2_tbl->getTableInfo().name, fmt::format("t_{}", part2_id));
        auto part3_tbl = mustGetSyncedTable(part3_id);
        ASSERT_EQ(part3_tbl->getTableInfo().name, fmt::format("t_{}", part3_id));
        auto logical_tbl = mustGetSyncedTable(logical_table_id);
        ASSERT_EQ(logical_tbl->getTableInfo().name, new_tbl_name);
    }


    // drop one partition
    resetSchemas();
    MockTiDB::instance().dropPartition(db_name, new_tbl_name, part1_id);
    refreshSchema();
    refreshTableSchema(logical_table_id);
    refreshTableSchema(part1_id);
    refreshTableSchema(part2_id);
    refreshTableSchema(part3_id);
    auto part1_tbl = mustGetSyncedTable(part1_id);
    ASSERT_EQ(part1_tbl->isTombstone(), true);
}
CATCH

struct NGramBloomExchange
{
    NGramBloomExchange(SchemaSyncTest & test_, Context & context_, bool configured, bool cross_database = false)
        : test(test_)
        , context(context_)
        , nt_db(cross_database ? "other_db" : db)
        , builder(getter, context, databases, mapping)
    {
        db_id = mock.newDataBase(db);
        nt_db_id = cross_database ? mock.newDataBase(nt_db) : db_id;
        const auto columns = ColumnsDescription({{"label", typeFromString("String")}});
        incoming = mock.newTable(nt_db, "nt", columns, 10, "");
        logical = mock.newTable(db, "pt", columns, 10, "");
        outgoing = mock.newPartition(logical, "p0", 10, true);
        unchanged = mock.newPartition(logical, "p1", 10, true);
        for (const auto * name : {"pt", "nt"})
        {
            auto & info = table(name);
            info.state = TiDB::StatePublic;
            info.replica_info.count = 1;
            if (configured)
                info.tiflash_ngram_bloom = {{info.columns.front().id, NGramSize::Trigram}};
        }
        trigram = {{table("pt").columns.front().id, NGramSize::Trigram}};

        getter.read_tso = 100;
        builder.syncAllSchema();
        for (auto id : {outgoing, unchanged})
            EXPECT_TRUE(builder.applyTable(db_id, logical, id, false));
        // Open every writer before the exchange so a lazy initialization cannot hide stale state.
        for (auto id : {logical, incoming, outgoing, unchanged})
            checkConfig(id, configured ? trigram : NGramBloomColumnSizes{});
        getter.read_tso = 200;
    }

    TiDB::TableInfo & table(const String & name)
    {
        return mock.getTableByName(name == "nt" ? nt_db : db, name)->table_info;
    }

    // Change only the upstream snapshot. The caller controls the order in which TiFlash replays its diffs.
    SchemaDiff exchangeInTiDB()
    {
        auto standalone = table("nt");
        mock.dropTable(context, nt_db, "nt", false);
        standalone.id = outgoing;
        mock.addTable(nt_db, std::move(standalone));
        table("pt").partition.definitions.front().id = incoming;

        SchemaDiff diff{};
        diff.type = SchemaActionType::ExchangeTablePartition;
        diff.schema_id = nt_db_id;
        diff.old_schema_id = nt_db_id;
        diff.old_table_id = incoming;
        diff.table_id = outgoing;
        auto & affected = diff.affected_opts.emplace_back();
        affected.schema_id = db_id;
        affected.table_id = logical;
        return diff;
    }

    void replayDDL(TableID id, SchemaActionType action = SchemaActionType::ModifyTiFlashNgramBloom)
    {
        SchemaDiff diff{};
        diff.type = action;
        diff.schema_id = id == logical ? db_id : nt_db_id;
        diff.table_id = id;
        builder.applyDiff(diff);
    }

    void checkConfig(TableID id, const NGramBloomColumnSizes & expected)
    {
        SCOPED_TRACE(id);
        auto storage = std::static_pointer_cast<StorageDeltaMerge>(test.mustGetSyncedTable(id));
        EXPECT_EQ(storage->getTableInfo().getNGramBloomColumns(), expected);
        EXPECT_EQ(storage->getStore()->hasNGramBloomColumns(), !expected.empty());
        EXPECT_EQ(storage->getStore()->getNGramBloomColumns(), expected);
        EXPECT_EQ(test.persistedNGramBloomColumns(storage), expected);
    }

    void checkAfterExchange(const NGramBloomColumnSizes & partitioned, const NGramBloomColumnSizes & standalone)
    {
        for (auto id : {logical, incoming, unchanged})
        {
            EXPECT_EQ(mapping.findDatabaseIDAndLogicalTableID(id), std::make_tuple(true, db_id, logical));
            checkConfig(id, partitioned);
        }
        EXPECT_EQ(mapping.findDatabaseIDAndLogicalTableID(outgoing), std::make_tuple(true, nt_db_id, outgoing));
        checkConfig(outgoing, standalone);
    }

    SchemaSyncTest & test;
    Context & context;
    MockTiDB & mock = MockTiDB::instance();
    const String db = "ngram_exchange";
    const String nt_db;
    DatabaseID nt_db_id;
    DatabaseID db_id;
    TableID logical;
    TableID incoming; // nt becomes pt.p0
    TableID outgoing; // pt.p0 becomes nt
    TableID unchanged; // pt.p1
    NGramBloomColumnSizes trigram;
    MockSchemaGetter getter;
    DatabaseInfoCache databases;
    TableIDMap mapping{Logger::get()};
    SchemaBuilder<MockSchemaGetter, SchemaNameMapper> builder;
};

TEST_F(SchemaSyncTest, NGramBloomHistoricalDecodeDoesNotAdvanceConfigWatermark)
try
{
    NGramBloomExchange tables(*this, global_ctx, true);
    const auto id = tables.incoming;
    auto & current = tables.table("nt");
    auto historical = current;
    historical.tiflash_ngram_bloom.clear();
    WatermarkMetadataService service;
    service.history_key = service.tableKey(tables.db_id, id);
    service.latest_info = historical.serialize();
    service.start();
    SchemaGetter getter(&service.cluster, 300, NullspaceID);
    SchemaBuilder<SchemaGetter, SchemaNameMapper> builder(getter, global_ctx, tables.databases, tables.mapping);
    ASSERT_TRUE(builder.applyTable(tables.db_id, id, id, true));
    ASSERT_EQ(service.historical_reads.load(), 1);
    tables.checkConfig(id, tables.trigram);
    current.tiflash_ngram_bloom = {{current.columns.front().id, NGramSize::Bigram}};
    tables.getter.read_tso = 200;
    tables.replayDDL(id);
    tables.checkConfig(id, current.tiflash_ngram_bloom);

    // The current full read is stale for decoding but newer than the last configuration.
    current.tiflash_ngram_bloom.clear();
    tables.getter.read_tso = 250;
    ASSERT_TRUE(tables.builder.applyTable(tables.db_id, id, id, false));
    tables.checkConfig(id, {});
    const auto current_name = current.columns.front().name;
    current.columns.front().name = "delayed_label";
    current.tiflash_ngram_bloom = tables.trigram;
    tables.getter.read_tso = 225;
    ASSERT_TRUE(tables.builder.applyTable(tables.db_id, id, id, false));
    tables.checkConfig(id, {});
    auto storage = std::static_pointer_cast<StorageDeltaMerge>(mustGetSyncedTable(id));
    EXPECT_TRUE(storage->getStore()->getHeader()->has(current_name));
    EXPECT_EQ(persistedTableInfo(storage).columns.front().name, current_name);
    auto lock = storage->lockStructureForShare(getThreadNameAndID());
    EXPECT_EQ(storage->getSchemaSnapshotAndBlockForDecoding(lock, false, true).first->schema_read_tso, 300);
}
CATCH

TEST_F(SchemaSyncTest, NGramBloomExchangeThenUnset)
try
{
    NGramBloomExchange tables(*this, global_ctx, /*configured=*/true);
    tables.builder.applyDiff(tables.exchangeInTiDB());
    tables.table("pt").tiflash_ngram_bloom.clear();
    tables.getter.read_tso = 300;
    tables.replayDDL(tables.logical);
    tables.checkAfterExchange({}, tables.trigram);
}
CATCH

TEST_F(SchemaSyncTest, NGramBloomExchangeThenSet)
try
{
    NGramBloomExchange tables(*this, global_ctx, /*configured=*/false);
    tables.builder.applyDiff(tables.exchangeInTiDB());
    tables.table("pt").tiflash_ngram_bloom = tables.trigram;
    tables.getter.read_tso = 300;
    tables.replayDDL(tables.logical);
    tables.checkAfterExchange(tables.trigram, {});
}
CATCH

TEST_F(SchemaSyncTest, NGramBloomExchangeDifferentConfigurations)
try
{
    NGramBloomExchange tables(*this, global_ctx, true);
    const NGramBloomColumnSizes bigram{{tables.table("nt").columns.front().id, NGramSize::Bigram}};
    tables.table("nt").tiflash_ngram_bloom = bigram;
    tables.replayDDL(tables.incoming);
    tables.getter.read_tso = 300;
    tables.builder.applyDiff(tables.exchangeInTiDB());
    tables.checkAfterExchange(tables.trigram, bigram);

    // Only the partitioned table is configured when the same IDs are exchanged back.
    tables.table("nt").tiflash_ngram_bloom.clear();
    tables.getter.read_tso = 400;
    tables.replayDDL(tables.outgoing);
    std::swap(tables.incoming, tables.outgoing);
    tables.getter.read_tso = 500;
    tables.builder.applyDiff(tables.exchangeInTiDB());
    tables.checkAfterExchange(tables.trigram, {});
}
CATCH

TEST_F(SchemaSyncTest, NGramBloomExchangeAfterBothUnsetsInOneBatch)
try
{
    NGramBloomExchange tables(*this, global_ctx, /*configured=*/true);
    tables.table("nt").tiflash_ngram_bloom.clear();
    tables.table("pt").tiflash_ngram_bloom.clear();
    const auto exchange = tables.exchangeInTiDB();
    // All three diffs share the final snapshot, in which the original standalone ID is already a partition.
    tables.replayDDL(tables.incoming);
    tables.replayDDL(tables.logical);
    // The final partition list is ahead of the local mapping. Do not publish to the standalone table yet.
    tables.checkConfig(tables.incoming, tables.trigram);
    tables.builder.applyDiff(exchange);
    tables.checkAfterExchange({}, {});
}
CATCH

TEST_F(SchemaSyncTest, NGramBloomExchangeTwiceAcrossDatabasesInOneBatch)
try
{
    NGramBloomExchange tables(*this, global_ctx, /*configured=*/true, /*cross_database=*/true);
    const auto first = tables.exchangeInTiDB();
    std::swap(tables.incoming, tables.outgoing);
    const auto second = tables.exchangeInTiDB();
    tables.table("pt").tiflash_ngram_bloom.clear();

    // The first exchange's incoming partition is already back in the other database in this snapshot.
    tables.builder.applyDiff(first);
    EXPECT_FALSE(mustGetSyncedTable(tables.outgoing)->isTombstone());
    tables.checkConfig(tables.outgoing, tables.trigram);
    tables.builder.applyDiff(second);
    tables.replayDDL(tables.logical);
    tables.checkAfterExchange({}, tables.trigram);
    EXPECT_TRUE(getTiFlashDatabase(tables.nt_db)
                    ->isTableExist(global_ctx, mustGetSyncedTable(tables.outgoing)->getTableName()));
    EXPECT_TRUE(
        getTiFlashDatabase(tables.db)->isTableExist(global_ctx, mustGetSyncedTable(tables.incoming)->getTableName()));
}
CATCH

TEST_F(SchemaSyncTest, NGramBloomExchangeColdFullSync)
try
{
    NGramBloomExchange tables(*this, global_ctx, /*configured=*/true);
    tables.builder.applyDiff(tables.exchangeInTiDB());
    ASSERT_EQ(mustGetSyncedTable(tables.incoming)->getTableInfo().belonging_table_id, InvalidTableID);
    ASSERT_EQ(mustGetSyncedTable(tables.outgoing)->getTableInfo().belonging_table_id, tables.logical);

    // Both writers still use trigrams. The cold sync must resolve each ID against its new owner.
    tables.table("pt").tiflash_ngram_bloom.clear();
    auto & nt = tables.table("nt");
    nt.tiflash_ngram_bloom = {{nt.columns.front().id, NGramSize::Bigram}};
    tables.getter.read_tso = 300;
    tables.mapping.clear();
    tables.builder.syncAllSchema();
    tables.checkAfterExchange({}, {{nt.columns.front().id, NGramSize::Bigram}});
}
CATCH

class NGramBloomRenameTest
    : public SchemaSyncTest
    , public testing::WithParamInterface<std::optional<NGramSize>>
{
protected:
    void renameTables(bool partition_first);

    void checkTable(NGramBloomExchange & tables, const TiDB::TableInfo & info, DatabaseID db_id)
    {
        auto check = [&](TableID id) {
            SCOPED_TRACE(id);
            EXPECT_EQ(tables.mapping.findDatabaseIDAndLogicalTableID(id), std::make_tuple(true, db_id, info.id));
            auto storage = mustGetSyncedTable(id);
            EXPECT_EQ(storage->getDatabaseName(), fmt::format("db_{}", db_id));
            EXPECT_EQ(storage->getTableInfo().tiflash_ngram_bloom, info.tiflash_ngram_bloom);
            tables.checkConfig(id, info.getNGramBloomColumns());
        };
        check(info.id);
        for (const auto & part : info.partition.definitions)
            check(part.id);
    }

    TiDB::TableInfo afterDDL(TiDB::TableInfo info)
    {
        if (!GetParam())
            info.tiflash_ngram_bloom.clear();
        else
            info.tiflash_ngram_bloom = {{info.columns.front().id, *GetParam()}};
        return info;
    }
};

void NGramBloomRenameTest::renameTables(bool partition_first)
try
{
    const auto target = MockTiDB::instance().newDataBase("target");
    NGramBloomExchange tables(*this, global_ctx, GetParam() != NGramSize::Trigram);
    const auto nt = afterDDL(tables.table("nt"));
    const auto pt = afterDDL(tables.table("pt"));
    WatermarkMetadataService service;
    service.current[service.tableKey(target, nt.id)] = nt.serialize();
    service.current[service.tableKey(target, pt.id)] = pt.serialize();
    service.start();
    SchemaGetter getter(&service.cluster, 300, NullspaceID);
    SchemaBuilder<SchemaGetter, SchemaNameMapper> builder(getter, global_ctx, tables.databases, tables.mapping);

    for (auto id : {nt.id, pt.id})
    {
        SchemaDiff config{};
        config.type = SchemaActionType::ModifyTiFlashNgramBloom;
        config.schema_id = tables.db_id;
        config.table_id = id;
        builder.applyDiff(config);
    }
    checkTable(tables, tables.table("nt"), tables.db_id);
    checkTable(tables, tables.table("pt"), tables.db_id);

    // TiDB's SetSchemaDiffForRenameTables puts only the subsequent tables in affected_opts.
    SchemaDiff rename{};
    rename.type = SchemaActionType::RenameTables;
    rename.old_schema_id = tables.db_id;
    rename.schema_id = target;
    rename.table_id = partition_first ? pt.id : nt.id;
    auto & second = rename.affected_opts.emplace_back();
    second.old_schema_id = tables.db_id;
    second.schema_id = target;
    second.table_id = partition_first ? nt.id : pt.id;
    second.old_table_id = second.table_id;
#ifndef NDEBUG
    {
        // Fail the first configuration publication after its rename. The second table must still be in the source database.
        FailPointHelper::enableFailPoint(FailPoints::exception_before_schema_metadata_persist);
        SCOPE_EXIT({ FailPointHelper::disableFailPoint(FailPoints::exception_before_schema_metadata_persist); });
        EXPECT_THROW(builder.applyDiff(rename), DB::Exception);
        checkTable(tables, tables.table("nt"), partition_first ? tables.db_id : target);
        checkTable(tables, tables.table("pt"), partition_first ? target : tables.db_id);
    }
#endif
    const auto reads = service.snapshot_reads.load();
    builder.applyDiff(rename);
    checkTable(tables, nt, target);
    checkTable(tables, pt, target);
    EXPECT_EQ(service.snapshot_reads.load(), reads + 2);

    // Older versions repeated the first table. Replaying the same rename must still read each table once.
    auto first = second;
    first.table_id = rename.table_id;
    first.old_table_id = rename.table_id;
    rename.affected_opts.insert(rename.affected_opts.begin(), first);
    builder.applyDiff(rename);
    EXPECT_EQ(service.snapshot_reads.load(), reads + 4);
    EXPECT_EQ(service.historical_reads.load(), 0);
    checkTable(tables, nt, target);
    checkTable(tables, pt, target);
}
CATCH

TEST_P(NGramBloomRenameTest, RenameTables)
{
    renameTables(/*partition_first=*/false);
}

TEST_P(NGramBloomRenameTest, RenameTablesPartitionFirst)
{
    renameTables(/*partition_first=*/true);
}

TEST_P(NGramBloomRenameTest, RenameTablesSingleEntriesAndReturn)
try
{
    const auto middle = MockTiDB::instance().newDataBase("middle");
    NGramBloomExchange tables(*this, global_ctx, GetParam() != NGramSize::Trigram, /*cross_database=*/true);
    const auto & initial = tables.table("nt");
    const auto nt = afterDDL(initial);
    const auto pt = afterDDL(tables.table("pt"));
    WatermarkMetadataService service;
    service.current[service.tableKey(tables.db_id, nt.id)] = nt.serialize();
    service.current[service.tableKey(tables.nt_db_id, pt.id)] = pt.serialize();
    service.history_key = service.tableKey(middle, nt.id);
    service.latest_info = nt.serialize();
    service.start();
    SchemaGetter getter(&service.cluster, 300, NullspaceID);
    SchemaBuilder<SchemaGetter, SchemaNameMapper> builder(getter, global_ctx, tables.databases, tables.mapping);

    SchemaDiff top_only{};
    top_only.type = SchemaActionType::RenameTables;
    top_only.table_id = pt.id;
    top_only.schema_id = tables.nt_db_id;
    builder.applyDiff(top_only);
    checkTable(tables, pt, tables.nt_db_id);

    SchemaDiff list_only{};
    list_only.type = SchemaActionType::RenameTables;
    auto & move = list_only.affected_opts.emplace_back();
    move.table_id = nt.id;
    move.schema_id = middle;
    builder.applyDiff(list_only);
    EXPECT_FALSE(tables.mapping.tableIDInTwoMaps(0));
    checkTable(tables, initial, middle);
    EXPECT_EQ(service.snapshot_reads.load(), 2);

    // A later move back to the top-level destination is a real rename, even for the same table ID.
    SchemaDiff round_trip = list_only;
    round_trip.table_id = nt.id;
    round_trip.schema_id = tables.db_id;
    auto & back = round_trip.affected_opts.emplace_back();
    back.table_id = nt.id;
    back.schema_id = tables.db_id;
    builder.applyDiff(round_trip);
    EXPECT_EQ(service.snapshot_reads.load(), 5);
    EXPECT_EQ(service.historical_reads.load(), 2);
    checkTable(tables, nt, tables.db_id);
}
CATCH

TEST_P(NGramBloomRenameTest, RenamePartitionedTableAfterConfigDDL)
try
{
    NGramBloomExchange tables(*this, global_ctx, GetParam() != NGramSize::Trigram, /*cross_database=*/true);
    const auto & pt = tables.table("pt");
    const auto final_info = afterDDL(pt);
    WatermarkMetadataService service;
    service.current[service.tableKey(tables.nt_db_id, pt.id)] = final_info.serialize();
    service.start();
    SchemaGetter getter(&service.cluster, 300, NullspaceID);
    SchemaBuilder<SchemaGetter, SchemaNameMapper> builder(getter, global_ctx, tables.databases, tables.mapping);
    SchemaDiff diff{};
    diff.type = SchemaActionType::ModifyTiFlashNgramBloom;
    diff.schema_id = tables.db_id;
    diff.table_id = pt.id;
    builder.applyDiff(diff);
    checkTable(tables, pt, tables.db_id);

    diff.type = SchemaActionType::RenameTable;
    diff.schema_id = tables.nt_db_id;
    builder.applyDiff(diff);
    checkTable(tables, final_info, tables.nt_db_id);
    EXPECT_EQ(service.snapshot_reads.load(), 2);
}
CATCH

TEST_P(NGramBloomRenameTest, RenameTableViaHistory)
try
{
    NGramBloomExchange tables(*this, global_ctx, GetParam() != NGramSize::Trigram, /*cross_database=*/true);
    const auto middle = tables.mock.newDataBase("middle");
    tables.builder.syncAllSchema();
    const auto & initial = tables.table("nt");
    const auto final_info = afterDDL(initial);
    auto historical = initial;
    historical.tiflash_ngram_bloom = {{initial.columns.front().id, NGramSize::Bigram}};

    WatermarkMetadataService service;
    service.history_key = service.tableKey(middle, initial.id);
    service.latest_info = historical.serialize();
    service.current[service.tableKey(tables.db_id, initial.id)] = final_info.serialize();
    service.start();
    SchemaGetter getter(&service.cluster, 300, NullspaceID);
    SchemaBuilder<SchemaGetter, SchemaNameMapper> builder(getter, global_ctx, tables.databases, tables.mapping);
    SchemaDiff diff{};
    diff.type = SchemaActionType::ModifyTiFlashNgramBloom;
    diff.schema_id = tables.nt_db_id;
    diff.table_id = initial.id;
    builder.applyDiff(diff);

    diff.type = SchemaActionType::RenameTable;
    diff.schema_id = middle;
    builder.applyDiff(diff);
    // The intermediate database has only a historical bigram definition. Keep the original configuration until the final rename.
    checkTable(tables, initial, middle);
    EXPECT_EQ(service.snapshot_reads.load(), 2);
    diff.schema_id = tables.db_id;
#ifndef NDEBUG
    {
        FailPointHelper::enableFailPoint(FailPoints::exception_before_schema_metadata_persist);
        SCOPE_EXIT({ FailPointHelper::disableFailPoint(FailPoints::exception_before_schema_metadata_persist); });
        EXPECT_THROW(builder.applyDiff(diff), DB::Exception);
        // Rename succeeded, so replay must refresh even if the table is already at the destination.
        checkTable(tables, initial, tables.db_id);
    }
#endif
    const auto reads = service.snapshot_reads.load();
    builder.applyDiff(diff);
    checkTable(tables, final_info, tables.db_id);
    EXPECT_EQ(service.snapshot_reads.load(), reads + 1);
    EXPECT_EQ(service.historical_reads.load(), 1);
}
CATCH

TEST_P(NGramBloomRenameTest, RecoverTableAfterConfigDDL)
try
{
    NGramBloomExchange tables(*this, global_ctx, GetParam() != NGramSize::Trigram);
    WatermarkMetadataService absent;
    absent.start();
    SchemaGetter getter(&absent.cluster, 200, NullspaceID);
    SchemaBuilder<SchemaGetter, SchemaNameMapper> dropper(getter, global_ctx, tables.databases, tables.mapping);
    SchemaDiff diff{};
    diff.schema_id = tables.db_id;
    for (const auto * name : {"pt", "nt"})
    {
        diff.table_id = tables.table(name).id;
        diff.type = SchemaActionType::ModifyTiFlashNgramBloom;
        dropper.applyDiff(diff);
        diff.type = SchemaActionType::DropTable;
        dropper.applyDiff(diff);
    }
    ASSERT_EQ(absent.snapshot_reads.load(), 2);
    for (auto id : {tables.logical, tables.incoming, tables.outgoing, tables.unchanged})
        ASSERT_TRUE(mustGetSyncedTable(id)->isTombstone());
    WatermarkMetadataService current;
    const auto pt = afterDDL(tables.table("pt"));
    const auto nt = afterDDL(tables.table("nt"));
    for (const auto * info : {&pt, &nt})
        current.current[current.tableKey(tables.db_id, info->id)] = info->serialize();
    current.start();
    SchemaGetter reader(&current.cluster, 300, NullspaceID);
    SchemaBuilder<SchemaGetter, SchemaNameMapper> restore(reader, global_ctx, tables.databases, tables.mapping);
    diff.type = SchemaActionType::RecoverTable;
    for (const auto * info : {&pt, &nt})
    {
        diff.table_id = info->id;
        restore.applyDiff(diff);
        checkTable(tables, *info, tables.db_id);
    }
    for (auto id : {tables.logical, tables.incoming, tables.outgoing, tables.unchanged})
        EXPECT_FALSE(mustGetSyncedTable(id)->isTombstone());
    EXPECT_EQ(current.snapshot_reads.load(), 2);
}
CATCH

TEST_P(NGramBloomRenameTest, RecoverDatabaseAfterConfigDDL)
try
{
    NGramBloomExchange tables(*this, global_ctx, GetParam() != NGramSize::Trigram);
    SchemaDiff diff{};
    diff.schema_id = tables.db_id;
    diff.type = SchemaActionType::DropSchema;
    tables.builder.applyDiff(diff);
    for (auto id : {tables.logical, tables.incoming, tables.outgoing, tables.unchanged})
        ASSERT_TRUE(mustGetSyncedTable(id)->isTombstone());
    auto db = getTiFlashDatabase(tables.db);
    ASSERT_TRUE(db->isTombstone());
    // The previous sync could not see the configuration changes made just before DROP DATABASE.
    for (const auto * name : {"pt", "nt"})
        tables.table(name) = afterDDL(tables.table(name));
    tables.getter.read_tso = 300;
    diff.type = SchemaActionType::ActionRecoverSchema;
#ifndef NDEBUG
    {
        FailPointHelper::enableFailPoint(FailPoints::exception_before_schema_metadata_persist);
        SCOPE_EXIT({ FailPointHelper::disableFailPoint(FailPoints::exception_before_schema_metadata_persist); });
        EXPECT_THROW(tables.builder.applyDiff(diff), DB::Exception);
        EXPECT_TRUE(db->isTombstone());
        EXPECT_FALSE(tables.databases.exists(tables.db_id));
    }
#endif
    tables.builder.applyDiff(diff);
    EXPECT_FALSE(db->isTombstone());
    EXPECT_TRUE(tables.databases.exists(tables.db_id));
    for (auto id : {tables.logical, tables.incoming, tables.outgoing, tables.unchanged})
        EXPECT_FALSE(mustGetSyncedTable(id)->isTombstone());
    for (const auto * name : {"pt", "nt"})
        checkTable(tables, tables.table(name), tables.db_id);
}
CATCH

TEST_P(NGramBloomRenameTest, RecoverTableFromHistory)
try
{
    NGramBloomExchange tables(*this, global_ctx, GetParam() != NGramSize::Trigram);
    const auto initial = tables.table("pt");
    SchemaDiff diff{};
    diff.schema_id = tables.db_id;
    diff.table_id = initial.id;
    diff.type = SchemaActionType::DropTable;
    tables.builder.applyDiff(diff);
    for (auto id : {tables.logical, tables.outgoing, tables.unchanged})
        ASSERT_TRUE(mustGetSyncedTable(id)->isTombstone());
    WatermarkMetadataService archive;
    archive.history_key = archive.tableKey(tables.db_id, initial.id);
    archive.latest_info = afterDDL(initial).serialize();
    archive.start();
    SchemaGetter getter(&archive.cluster, 300, NullspaceID);
    SchemaBuilder<SchemaGetter, SchemaNameMapper> restore(getter, global_ctx, tables.databases, tables.mapping);
    diff.type = SchemaActionType::RecoverTable;
    restore.applyDiff(diff);
    for (auto id : {tables.logical, tables.outgoing, tables.unchanged})
        EXPECT_FALSE(mustGetSyncedTable(id)->isTombstone());
    checkTable(tables, initial, tables.db_id);
    EXPECT_EQ(archive.historical_reads.load(), 1);
}
CATCH

TEST_P(NGramBloomRenameTest, RecoverTableRetryAfterConfigPersistFailure)
try
{
    NGramBloomExchange tables(*this, global_ctx, GetParam() != NGramSize::Trigram);
    auto & info = tables.table("pt");
    const auto initial = info;
    SchemaDiff diff{};
    diff.schema_id = tables.db_id;
    diff.table_id = initial.id;
    diff.type = SchemaActionType::DropTable;
    tables.builder.applyDiff(diff);
    info = afterDDL(initial);
    tables.getter.read_tso = 300;
    diff.type = SchemaActionType::RecoverTable;
#ifndef NDEBUG
    {
        FailPointHelper::enableFailPoint(FailPoints::exception_before_schema_metadata_persist);
        SCOPE_EXIT({ FailPointHelper::disableFailPoint(FailPoints::exception_before_schema_metadata_persist); });
        EXPECT_THROW(tables.builder.applyDiff(diff), DB::Exception);
        // All partitions are already live when persistence fails. Retry must still publish the configuration.
        for (auto id : {tables.logical, tables.outgoing, tables.unchanged})
            EXPECT_FALSE(mustGetSyncedTable(id)->isTombstone());
        checkTable(tables, initial, tables.db_id);
    }
#endif
    tables.builder.applyDiff(diff);
    checkTable(tables, info, tables.db_id);
}
CATCH

TEST_P(NGramBloomRenameTest, RecoverDatabaseMixedSnapshots)
try
{
    NGramBloomExchange tables(*this, global_ctx, GetParam() != NGramSize::Trigram);
    SchemaDiff diff{};
    diff.schema_id = tables.db_id;
    diff.type = SchemaActionType::DropSchema;
    tables.builder.applyDiff(diff);
    tables.mapping.emplaceTableID(std::numeric_limits<TableID>::max(), tables.db_id);
    const auto & pt = tables.table("pt");
    const auto nt = afterDDL(tables.table("nt"));
    WatermarkMetadataService service;
    WriteBufferFromOwnString db_key;
    db_key.write("m", 1);
    EncodeBytes("DBs", db_key);
    EncodeUInt<UInt64>('h', db_key);
    EncodeBytes(SchemaGetter::getDBKey(tables.db_id), db_key);
    service.current[db_key.releaseStr()] = tables.mock.getDBInfoByID(tables.db_id)->serialize();
    service.current[service.tableKey(tables.db_id, nt.id)] = nt.serialize();
    service.history_key = service.tableKey(tables.db_id, pt.id);
    service.latest_info = afterDDL(pt).serialize();
    service.start();
    SchemaGetter getter(&service.cluster, 300, NullspaceID);
    SchemaBuilder<SchemaGetter, SchemaNameMapper> builder(getter, global_ctx, tables.databases, tables.mapping);
    diff.type = SchemaActionType::ActionRecoverSchema;
    builder.applyDiff(diff);
    EXPECT_FALSE(getTiFlashDatabase(tables.db)->isTombstone());
    for (auto id : {tables.logical, tables.incoming, tables.outgoing, tables.unchanged})
        EXPECT_FALSE(mustGetSyncedTable(id)->isTombstone());
    checkTable(tables, pt, tables.db_id);
    checkTable(tables, nt, tables.db_id);
    EXPECT_EQ(service.snapshot_reads.load(), 4);
    EXPECT_EQ(service.historical_reads.load(), 2);
}
CATCH

INSTANTIATE_TEST_CASE_P(
    ConfigDDL,
    NGramBloomRenameTest,
    testing::Values(NGramSize::Trigram, NGramSize::Bigram, std::nullopt),
    [](const auto & param) {
        return param.param == NGramSize::Trigram ? "Set" : param.param == NGramSize::Bigram ? "Change" : "Unset";
    });

TEST_F(SchemaSyncTest, NGramBloomUnsetWithPartitionDDL)
try
{
    const String db = "ngram_partition_db";
    auto & mock = MockTiDB::instance();
    const auto db_id = mock.newDataBase(db);
    const auto table_id = mock.newTable(db, "t", ColumnsDescription({{"label", typeFromString("String")}}), 10, "");
    const auto old_partition = mock.newPartition(table_id, "p0", 10, true);
    auto & remote = mock.getTableByName(db, "t")->table_info;
    remote.replica_info.count = 1;
    remote.tiflash_ngram_bloom = {{remote.columns.front().id, NGramSize::Trigram}};

    // Raft apply resolves physical IDs through the TMTContext's syncer.
    auto manager = global_ctx.getTMTContext().getSchemaSyncerManager();
    manager->reset(NullspaceID);
    SCOPE_EXIT({ manager->reset(NullspaceID); });
    ASSERT_TRUE(manager->syncSchemas(global_ctx, NullspaceID));
    ASSERT_TRUE(manager->syncTableSchema(global_ctx, NullspaceID, old_partition));
    auto old_storage = mustGetSyncedTable(old_partition);
    ASSERT_FALSE(old_storage->getTableInfo().getNGramBloomColumns().empty());

    // Replay UNSET against the same final snapshot that the syncer will use for ADD/DROP PARTITION.
    remote.tiflash_ngram_bloom.clear();
    const auto new_partition = mock.newPartition(table_id, "p1", 20, true);
    mock.dropPartition(db, "t", old_partition);
    MockSchemaGetter getter;
    DatabaseInfoCache databases;
    TableIDMap mapping(Logger::get());
    mapping.emplaceTableID(table_id, db_id);
    mapping.emplacePartitionTableID(old_partition, table_id);
    SchemaBuilder<MockSchemaGetter, SchemaNameMapper> builder(getter, global_ctx, databases, mapping);
    SchemaDiff unset{};
    unset.type = SchemaActionType::ModifyTiFlashNgramBloom;
    unset.schema_id = db_id;
    unset.table_id = table_id;
    builder.applyDiff(unset);
    EXPECT_TRUE(mustGetSyncedTable(table_id)->getTableInfo().tiflash_ngram_bloom.empty());
    ASSERT_TRUE(manager->syncSchemas(global_ctx, NullspaceID));
    EXPECT_TRUE(old_storage->isTombstone());
    EXPECT_TRUE(manager->syncTableSchema(global_ctx, NullspaceID, new_partition));

    WriteBufferFromOwnString encoded;
    encodeRowV2(remote, {String("partition_row")}, encoded);
    auto key = RecordKVFormat::decodeTiKVKey(RecordKVFormat::genKey(new_partition, 1));
    RegionDataReadInfoList rows;
    rows.emplace_back(
        RecordKVFormat::getRawTiDBPK(key),
        static_cast<UInt8>(Region::PutFlag),
        150,
        std::make_shared<const TiKVValue>(encoded.releaseStr()));
    auto region = RegionBench::makeRegionForTable(999, new_partition, 0, 100);
    ASSERT_NO_THROW(writeRegionDataToStorage(global_ctx, region, rows, Logger::get()));

    // A full sync repairs the ID mapping, so read the actual data to catch an acknowledged but lost row.
    manager->reset(NullspaceID);
    ASSERT_TRUE(manager->syncSchemas(global_ctx, NullspaceID));
    ASSERT_TRUE(manager->syncTableSchema(global_ctx, NullspaceID, new_partition));
    auto store = std::static_pointer_cast<StorageDeltaMerge>(mustGetSyncedTable(new_partition))->getStore();
    auto streams = store->readRaw(global_ctx, global_ctx.getSettingsRef(), store->getTableColumns(), 1, true);
    Strings values;
    for (auto & stream : streams)
    {
        stream->readPrefix();
        while (auto block = stream->read())
            for (size_t i = 0; i < block.rows(); ++i)
                values.push_back((*block.getByName("label").column)[i].safeGet<String>());
        stream->readSuffix();
    }
    EXPECT_EQ(values, Strings{"partition_row"});
}
CATCH

TEST_F(SchemaSyncTest, NGramBloomDuringCrossDatabaseRenameRecovery)
try
{
    const String db = "ngram_old_db";
    const String target = "ngram_new_db";
    auto & mock = MockTiDB::instance();
    mock.newDataBase(db);
    mock.newDataBase(target);
    auto [table_id, partitions] = mock.newPartitionTable(
        db,
        "t",
        ColumnsDescription({{"label", typeFromString("String")}}),
        10,
        "",
        {"p0", "p1"});
    refreshSchema();
    for (auto id : partitions)
        refreshTableSchema(id);
    auto old_db = std::static_pointer_cast<DatabaseTiFlash>(getTiFlashDatabase(db));
    auto new_db = getTiFlashDatabase(target);
    const auto logical_name = mustGetSyncedTable(table_id)->getTableName();
    // Interrupt the rename immediately after moving the logical table. Both partitions are still in the old DB.
    mock.renameTableTo(db, "t", target, "moved");
    old_db->renameTable(global_ctx, logical_name, *new_db, logical_name, target, "moved");
    for (auto id : partitions)
        ASSERT_TRUE(old_db->isTableExist(global_ctx, mustGetSyncedTable(id)->getTableName()));
    auto & remote = mock.getTableByName(target, "moved")->table_info;
    remote.tiflash_ngram_bloom = {{remote.columns.front().id, NGramSize::Trigram}};
    const NGramBloomColumnSizes expected{{remote.columns.front().id, NGramSize::Trigram}};

    for (size_t attempt = 0; attempt < 2; ++attempt)
    {
        SCOPED_TRACE(attempt);
        resetSchemas();
        ASSERT_NO_THROW(refreshSchema());
        for (auto id : partitions)
        {
            auto storage = mustGetSyncedTable(id);
            const auto name = storage->getTableName();
            EXPECT_FALSE(old_db->isTableExist(global_ctx, name));
            EXPECT_TRUE(new_db->isTableExist(global_ctx, name));
            EXPECT_EQ(storage->getTableInfo().getNGramBloomColumns(), expected);
            EXPECT_EQ(persistedNGramBloomColumns(storage), expected);
        }
    }
}
CATCH

TEST_F(SchemaSyncTest, NGramBloomSnapshotOnLazyPartitionCreation)
try
{
    const String db = "ngram_lazy_db";
    auto & mock = MockTiDB::instance();
    auto db_id = mock.newDataBase(db);
    auto table_id = mock.newTable(db, "t", ColumnsDescription({{"label", typeFromString("String")}}), 10, "");
    auto partition_id = mock.newPartition(table_id, "p0", 20, true);
    auto & remote = mock.getTableByName(db, "t")->table_info;
    remote.tiflash_ngram_bloom = {{remote.columns.front().id, NGramSize::Trigram}};
    refreshSchema();
    ASSERT_FALSE(global_ctx.getTMTContext().getStorages().get(NullspaceID, partition_id));

    MockSchemaGetter getter;
    DatabaseInfoCache databases;
    TableIDMap mapping(Logger::get());
    SchemaBuilder<MockSchemaGetter, SchemaNameMapper> builder(getter, global_ctx, databases, mapping);
    getter.read_tso = 300;
    ASSERT_TRUE(builder.applyTable(db_id, table_id, partition_id, false));
    auto storage = mustGetSyncedTable(partition_id);
    const NGramBloomColumnSizes expected{{remote.columns.front().id, NGramSize::Trigram}};
    ASSERT_EQ(storage->getTableInfo().getNGramBloomColumns(), expected);

    remote.tiflash_ngram_bloom.clear();
    getter.read_tso = 250;
    SchemaDiff stale{};
    stale.type = SchemaActionType::ModifyTiFlashNgramBloom;
    stale.schema_id = db_id;
    stale.table_id = table_id;
    builder.applyDiff(stale);
    EXPECT_EQ(storage->getTableInfo().getNGramBloomColumns(), expected);
    EXPECT_EQ(persistedNGramBloomColumns(storage), expected);
}
CATCH

TEST_F(SchemaSyncTest, NGramBloomLocalAlterDoesNotPublishConfiguration)
try
{
    const String db = "ngram_local_alter";
    auto & mock = MockTiDB::instance();
    mock.newDataBase(db);
    const auto id = mock.newTable(db, "t", ColumnsDescription({{"label", typeFromString("String")}}), 10, "");
    refreshSchema();
    auto storage = std::static_pointer_cast<StorageDeltaMerge>(mustGetSyncedTable(id));
    auto store = storage->getStore();
    ASSERT_FALSE(store->hasNGramBloomColumns());

    // A stale local copy must not publish a SET even before the first nonzero configuration watermark.
    {
        auto lock = storage->lockForAlter(getThreadNameAndID());
        auto local = storage->getTableInfo();
        local.tiflash_ngram_bloom = {{local.columns.front().id, NGramSize::Trigram}};
        ++local.replica_info.count;
        storage->alterSchemaChange(
            lock,
            local,
            storage->getDatabaseName(),
            storage->getTableName(),
            global_ctx,
            0,
            /*from_history=*/false);
        EXPECT_EQ(storage->getTableInfo().replica_info.count, local.replica_info.count);
    }
    EXPECT_TRUE(storage->getTableInfo().tiflash_ngram_bloom.empty());
    EXPECT_TRUE(persistedNGramBloomColumns(storage).empty());
    EXPECT_FALSE(store->hasNGramBloomColumns());
    EXPECT_TRUE(store->getNGramBloomColumns().empty());
}
CATCH

TEST_F(SchemaSyncTest, NGramBloomMapsLocalColumnsAndOrdersSnapshots)
try
{
    const String db = "ngram_order_db";
    auto & mock = MockTiDB::instance();
    auto db_id = mock.newDataBase(db);
    auto cols = ColumnsDescription({{"pk", typeFromString("Int64")}, {"label", typeFromString("String")}});
    auto table_id = mock.newTable(db, "t", cols, 10, "");
    refreshSchema();
    auto storage = mustGetSyncedTable(table_id);
    auto & info = mock.getTableByName(db, "t")->table_info;
    const auto label_id = info.columns.back().id;
    const NGramBloomColumnSizes trigram{{label_id, NGramSize::Trigram}};
    MockSchemaGetter getter;
    DatabaseInfoCache databases;
    TableIDMap mapping(Logger::get());
    SchemaBuilder<MockSchemaGetter, SchemaNameMapper> builder(getter, global_ctx, databases, mapping);
    auto sync_config = [&](UInt64 tso) {
        getter.read_tso = tso;
        SchemaDiff diff{};
        diff.type = SchemaActionType::ModifyTiFlashNgramBloom;
        diff.schema_id = db_id;
        diff.table_id = table_id;
        builder.applyDiff(diff);
    };
    auto full_read = [&](UInt64 tso) {
        getter.read_tso = tso;
        ASSERT_TRUE(builder.applyTable(db_id, table_id, table_id, false));
    };
    auto snapshot = [&] {
        auto lock = storage->lockStructureForShare(getThreadNameAndID());
        return storage->getSchemaSnapshotAndBlockForDecoding(lock, false, true).first;
    };
    full_read(100);
    const auto initial_epoch = snapshot()->decoding_schema_epoch;
    auto store = std::static_pointer_cast<StorageDeltaMerge>(storage)->getStore();
    mock.addColumnToTable(db, "t", {"other", typeFromString("Int64")}, Field(Int64{0}));
    std::swap(info.columns[1], info.columns[2]);
    info.columns[1].offset = 1;
    info.columns[2].offset = 2;
    info.tiflash_ngram_bloom = trigram;
    sync_config(200);
    EXPECT_EQ(storage->getTableInfo().columns.size(), 2);
    EXPECT_EQ(storage->getTableInfo().getNGramBloomColumns(), trigram);
    EXPECT_EQ(snapshot()->decoding_schema_epoch, initial_epoch);
    EXPECT_EQ(snapshot()->schema_read_tso, 100);
    EXPECT_EQ(store->getNGramBloomColumns(), trigram);

    // A delayed full read can publish its columns without replacing a newer configuration.
    info.tiflash_ngram_bloom.clear();
    full_read(175);
    EXPECT_EQ(storage->getTableInfo().columns.size(), 3);
    EXPECT_EQ(storage->getTableInfo().getNGramBloomColumns(), trigram);
    EXPECT_GT(snapshot()->decoding_schema_epoch, initial_epoch);
    EXPECT_EQ(snapshot()->schema_read_tso, 175);
    EXPECT_TRUE(store->getHeader()->has("other"));
    EXPECT_EQ(store->getNGramBloomColumns(), trigram);
    sync_config(150);
    EXPECT_EQ(storage->getTableInfo().getNGramBloomColumns(), trigram);

    // An unchanged refresh must still order subsequent requests.
    info.tiflash_ngram_bloom = trigram;
    sync_config(250);
    info.tiflash_ngram_bloom.clear();
    sync_config(225);
    EXPECT_EQ(storage->getTableInfo().getNGramBloomColumns(), trigram);
    full_read(300);
    EXPECT_TRUE(storage->getTableInfo().getNGramBloomColumns().empty());
    info.tiflash_ngram_bloom = trigram;
    sync_config(275);
    EXPECT_TRUE(storage->getTableInfo().getNGramBloomColumns().empty());
    EXPECT_TRUE(store->getNGramBloomColumns().empty());
    const auto unset_epoch = snapshot()->decoding_schema_epoch;

    // A future column reusing the name and position of the old column has a different physical ID.
    info.columns[2].id += 100;
    const NGramBloomColumnSizes replaced{{info.columns[2].id, NGramSize::Trigram}};
    info.tiflash_ngram_bloom = replaced;
    sync_config(350);
    EXPECT_EQ(storage->getTableInfo().tiflash_ngram_bloom, replaced);
    EXPECT_EQ(persistedNGramBloomColumns(storage), replaced);
    EXPECT_TRUE(storage->getTableInfo().getNGramBloomColumns().empty());
    EXPECT_EQ(storage->getTableInfo().columns[2].id, label_id);
    EXPECT_EQ(snapshot()->decoding_schema_epoch, unset_epoch);
    EXPECT_EQ(snapshot()->schema_read_tso, 300);
    EXPECT_TRUE(store->getNGramBloomColumns().empty());
    // This complete snapshot contains the replacement column but predates its SET.
    info.tiflash_ngram_bloom.clear();
    full_read(325);
    EXPECT_EQ(storage->getTableInfo().getNGramBloomColumns(), replaced);
    EXPECT_EQ(persistedNGramBloomColumns(storage), replaced);
    EXPECT_EQ(store->getNGramBloomColumns(), replaced);
    const auto replaced_epoch = snapshot()->decoding_schema_epoch;
    EXPECT_GT(replaced_epoch, unset_epoch);

    // Fail the metadata write and verify that retrying the same timestamp updates both disk and the live writer.
    info.tiflash_ngram_bloom.clear();
    const auto path = global_ctx.getDatabase(storage->getDatabaseName())->getTableMetadataPath(storage->getTableName());
    const auto backup = path + ".backup";
    {
        std::filesystem::rename(path, backup);
        SCOPE_EXIT({
            std::error_code ec;
            std::filesystem::rename(backup, path, ec);
            EXPECT_FALSE(ec) << ec.message();
        });
        EXPECT_THROW(sync_config(375), DB::Exception);
        EXPECT_EQ(storage->getTableInfo().getNGramBloomColumns(), replaced);
        EXPECT_EQ(store->getNGramBloomColumns(), replaced);
    }
    EXPECT_EQ(persistedNGramBloomColumns(storage), replaced);
    sync_config(375);
    EXPECT_TRUE(persistedNGramBloomColumns(storage).empty());
    EXPECT_TRUE(store->getNGramBloomColumns().empty());
    EXPECT_EQ(snapshot()->decoding_schema_epoch, replaced_epoch);
    EXPECT_EQ(snapshot()->schema_read_tso, 325);
}
CATCH

TEST_F(SchemaSyncTest, NGramBloomConfigDDL)
try
{
    SchemaDiff change{};
    change.deserialize(R"({"type":97,"version":1,"schema_id":1,"table_id":2,"old_schema_id":0,"old_table_id":0})");
    ASSERT_EQ(change.type, SchemaActionType::ModifyTiFlashNgramBloom);
    NGramBloomExchange tables(*this, global_ctx, false);
    auto & info = tables.table("pt");
    const auto col = info.columns.front().id;
    const NGramBloomColumnSizes bigram{{col, NGramSize::Bigram}};
    auto apply = [&] {
        tables.replayDDL(tables.logical, change.type);
    };
    auto check = [&](const NGramBloomColumnSizes & expected) {
        for (auto id : {tables.logical, tables.outgoing, tables.unchanged})
            tables.checkConfig(id, expected);
    };
    auto replay_unchanged = [&] {
        FailPointHelper::enableFailPoint(FailPoints::exception_before_schema_metadata_persist);
        SCOPE_EXIT({ FailPointHelper::disableFailPoint(FailPoints::exception_before_schema_metadata_persist); });
        EXPECT_NO_THROW(apply());
    };
    info.tiflash_ngram_bloom = tables.trigram;
    apply();
    replay_unchanged();
    check(tables.trigram);
    info.tiflash_ngram_bloom = bigram;
    apply();
    check(bigram);

    // Ordinary index diffs must not steal a later UNSET from the same snapshot.
    info.tiflash_ngram_bloom.clear();
    for (const auto action : {SchemaActionType::AddIndex, SchemaActionType::DropIndex, SchemaActionType::RenameIndex})
        tables.replayDDL(tables.logical, action);
    check(bigram);
#ifndef NDEBUG
    {
        FailPointHelper::enableFailPoint(FailPoints::exception_before_schema_metadata_persist);
        SCOPE_EXIT({ FailPointHelper::disableFailPoint(FailPoints::exception_before_schema_metadata_persist); });
        EXPECT_THROW(apply(), DB::Exception);
        check(bigram);
    }
#endif
    apply();
    replay_unchanged();
    check({});
    info.tiflash_ngram_bloom = tables.trigram;
    tables.builder.syncAllSchema();
    check(tables.trigram);
}
CATCH

TEST_F(SchemaSyncTest, NGramBloomColumnLifecycle)
try
{
    NGramBloomExchange tables(*this, global_ctx, true);
    auto & info = tables.table("pt");
    const auto old_id = info.columns.front().id;
    auto check = [&](const NGramBloomColumnSizes & expected) {
        for (auto id : {tables.logical, tables.outgoing, tables.unchanged})
            tables.checkConfig(id, expected);
    };
    auto & mock = tables.mock;
    mock.addColumnToTable(tables.db, "pt", {"other", typeFromString("String")}, Field{});
    const auto other_id = info.columns.back().id;
    const NGramBloomColumnSizes other{{other_id, NGramSize::Bigram}};
    info.tiflash_ngram_bloom[other_id] = NGramSize::Bigram;
    tables.replayDDL(tables.logical);
    for (auto id : {tables.logical, tables.outgoing, tables.unchanged})
    {
        auto storage = std::static_pointer_cast<StorageDeltaMerge>(mustGetSyncedTable(id));
        EXPECT_EQ(storage->getStore()->getNGramBloomColumns(), tables.trigram);
        EXPECT_EQ(persistedNGramBloomColumns(storage), info.tiflash_ngram_bloom);
    }
    mock.renameColumnInTable(tables.db, "pt", "label", "renamed");
    std::swap(info.columns[0], info.columns[1]);
    info.columns[0].offset = 0;
    info.columns[1].offset = 1;
    tables.getter.read_tso = 300;
    for (auto id : {tables.logical, tables.outgoing, tables.unchanged})
        ASSERT_TRUE(tables.builder.applyTable(tables.db_id, tables.logical, id, false));
    check(info.tiflash_ngram_bloom);

    // The DROP notifications must remove stale IDs immediately, without waiting for a full schema read.
    mock.dropColumnFromTable(tables.db, "pt", "renamed");
    info.tiflash_ngram_bloom.erase(old_id);
    tables.getter.read_tso = 400;
    tables.replayDDL(tables.logical, SchemaActionType::DropColumn);
    check(other);
    mock.addColumnToTable(tables.db, "pt", {"renamed", typeFromString("String")}, Field{});
    ASSERT_NE(info.columns.back().id, old_id);
    mock.dropColumnFromTable(tables.db, "pt", "other");
    info.tiflash_ngram_bloom.clear();
    tables.getter.read_tso = 500;
    tables.replayDDL(tables.logical, SchemaActionType::ActionMultiSchemaChange);
    check({});
    for (auto id : {tables.logical, tables.outgoing, tables.unchanged})
        ASSERT_TRUE(tables.builder.applyTable(tables.db_id, tables.logical, id, false));
    check({});
}
CATCH

TEST_F(SchemaSyncTest, NGramBloomRenameAndReplaceTable)
try
{
    NGramBloomExchange tables(*this, global_ctx, true);
    auto & mock = tables.mock;
    mock.renameTable(tables.db, "nt", "moved");
    tables.replayDDL(tables.incoming, SchemaActionType::RenameTable);
    EXPECT_EQ(mustGetSyncedTable(tables.incoming)->getTableInfo().name, "moved");
    tables.checkConfig(tables.incoming, tables.trigram);

    mock.truncateTable(tables.db, "moved");
    const auto truncate = mock.getSchemaDiff(mock.getVersion());
    ASSERT_TRUE(truncate);
    tables.builder.applyDiff(*truncate);
    EXPECT_TRUE(mustGetSyncedTable(tables.incoming)->isTombstone());
    const auto id = truncate->table_id;
    ASSERT_TRUE(tables.builder.applyTable(tables.db_id, id, id, false));
    tables.checkConfig(id, tables.trigram);

    // PARTITION BY and REMOVE PARTITIONING can both replace the logical ID.
    auto replace = [&](TableID old_id, TableID new_id, SchemaActionType action) {
        SchemaDiff diff{};
        diff.type = action;
        diff.schema_id = tables.db_id;
        diff.old_schema_id = tables.db_id;
        diff.old_table_id = old_id;
        diff.table_id = new_id;
        ++tables.getter.read_tso;
        tables.builder.applyDiff(diff);
        EXPECT_TRUE(mustGetSyncedTable(old_id)->isTombstone());
    };
    const auto columns = ColumnsDescription({{"label", typeFromString("String")}});
    mock.dropTable(global_ctx, tables.db, "moved", false);
    auto [logical, parts] = mock.newPartitionTable(tables.db, "moved", columns, 30, "", {"a", "b"});
    mock.getTableByName(tables.db, "moved")->table_info.tiflash_ngram_bloom = tables.trigram;
    replace(id, logical, SchemaActionType::ActionAlterTablePartitioning);
    tables.checkConfig(logical, tables.trigram);
    for (auto part : parts)
    {
        ASSERT_TRUE(tables.builder.applyTable(tables.db_id, logical, part, false));
        tables.checkConfig(part, tables.trigram);
    }
    mock.dropTable(global_ctx, tables.db, "moved", false);
    const auto standalone = mock.newTable(tables.db, "moved", columns, 40, "");
    mock.getTableByName(tables.db, "moved")->table_info.tiflash_ngram_bloom = tables.trigram;
    replace(logical, standalone, SchemaActionType::ActionRemovePartitioning);
    for (auto part : parts)
        EXPECT_TRUE(mustGetSyncedTable(part)->isTombstone());
    ASSERT_TRUE(tables.builder.applyTable(tables.db_id, standalone, standalone, false));
    tables.checkConfig(standalone, tables.trigram);
}
CATCH

TEST_F(SchemaSyncTest, NGramBloomPartitionLifecycle)
try
{
    NGramBloomExchange tables(*this, global_ctx, true);
    auto & info = tables.table("pt");
    auto & mock = tables.mock;
    auto added = mock.newPartition(tables.logical, "p2", 20, true);
    for (auto action :
         {SchemaActionType::AddTablePartition,
          SchemaActionType::TruncateTablePartition,
          SchemaActionType::ActionReorganizePartition})
    {
        const auto previous = added;
        if (action != SchemaActionType::AddTablePartition)
        {
            added = mock.newTableID();
            info.partition.definitions.back().id = added;
        }
        ++tables.getter.read_tso;
        tables.replayDDL(tables.logical, action);
        if (added != previous)
            EXPECT_TRUE(mustGetSyncedTable(previous)->isTombstone());
        EXPECT_EQ(tables.mapping.findTableIDInPartitionMap(added), tables.logical);
        ASSERT_TRUE(tables.builder.applyTable(tables.db_id, tables.logical, added, false));
        tables.checkConfig(added, tables.trigram);
    }
    info.partition.definitions.pop_back();
    --info.partition.num;
    tables.replayDDL(tables.logical, SchemaActionType::DropTablePartition);
    EXPECT_TRUE(mustGetSyncedTable(added)->isTombstone());
    tables.checkConfig(tables.unchanged, tables.trigram);
}
CATCH

TEST_F(SchemaSyncTest, NGramBloomReplicaRestoredAfterUnset)
try
{
    NGramBloomExchange tables(*this, global_ctx, true);
    auto & info = tables.table("pt");
    auto set_replicas = [&](UInt64 count) {
        info.replica_info.count = count;
        ++tables.getter.read_tso;
        tables.replayDDL(tables.logical, SchemaActionType::SetTiFlashReplica);
        for (auto id : {tables.logical, tables.outgoing, tables.unchanged})
        {
            EXPECT_EQ(mustGetSyncedTable(id)->getTableInfo().replica_info.count, count);
            tables.checkConfig(id, info.tiflash_ngram_bloom);
        }
    };
    set_replicas(0);
    set_replicas(1);
    set_replicas(0);
    info.tiflash_ngram_bloom.clear();
    ++tables.getter.read_tso;
    tables.replayDDL(tables.logical);
    set_replicas(1);
}
CATCH

TEST_F(SchemaSyncTest, VectorIndex)
try
{
    auto pd_client = global_ctx.getTMTContext().getPDClient();

    const String db_name = "mock_db";
    MockTiDB::instance().newDataBase(db_name);

    auto cols = ColumnsDescription({
        {"col1", typeFromString("Int64")},
        {"vec", typeFromString("Array(Float32)")},
    });

    // table_name, cols, pk_name
    auto t1_id = MockTiDB::instance().newTable(db_name, "t1", cols, pd_client->getTS(), "");
    refreshSchema();

    auto vector_index = std::make_shared<const TiDB::VectorIndexDefinition>(TiDB::VectorIndexDefinition{
        .kind = tipb::VectorIndexKind::HNSW,
        .dimension = 3,
        .distance_metric = tipb::VectorDistanceMetric::L2,
    });

    DM::tests::DeltaMergeStoreVectorBase dmsv;
    StorageDeltaMergePtr storage = std::static_pointer_cast<StorageDeltaMerge>(mustGetSyncedTable(t1_id));
    dmsv.store = storage->getStore();
    dmsv.db_context = std::make_shared<Context>(global_ctx.getGlobalContext());
    dmsv.vec_column_name = cols.getAllPhysical().back().name;
    dmsv.vec_column_id = mustGetSyncedTable(t1_id)->getTableInfo().getColumnID(dmsv.vec_column_name);
    const size_t num_rows_write = vector_index->dimension;
    // write to store
    dmsv.writeWithVecData(num_rows_write);
    // trigger mergeDelta for all segments
    dmsv.triggerMergeDelta();

    // add a vector index
    IndexID idx_id = 11;
    MockTiDB::instance().addVectorIndexToTable(db_name, "t1", idx_id, cols.getAllPhysical().back(), 0, vector_index);

    // sync schema, the VectorIndex in TableInfo is not get updated
    refreshSchema();
    auto idx_infos = mustGetSyncedTable(t1_id)->getTableInfo().index_infos;
    ASSERT_EQ(idx_infos.size(), 0);

    // sync table schema, the VectorIndex in TableInfo should be updated
    refreshTableSchema(t1_id);
    auto tbl_info = mustGetSyncedTable(t1_id)->getTableInfo();
    tbl_info = mustGetSyncedTable(t1_id)->getTableInfo();
    idx_infos = tbl_info.index_infos;
    ASSERT_EQ(idx_infos.size(), 1);
    for (const auto & idx : idx_infos)
    {
        ASSERT_EQ(idx.id, idx_id);
        ASSERT_NE(idx.vector_index, nullptr);
        ASSERT_EQ(idx.vector_index->kind, vector_index->kind);
        ASSERT_EQ(idx.vector_index->dimension, vector_index->dimension);
        ASSERT_EQ(idx.vector_index->distance_metric, vector_index->distance_metric);
    }

    // test read with ANN query after add a vector index
    {
        // check stable index has built for all segments
        dmsv.waitStableLocalIndexReady();
        LOG_INFO(Logger::get(), "waitStableLocalIndexReady done");
        const auto range = DM::RowKeyRange::newAll(dmsv.store->is_common_handle, dmsv.store->rowkey_column_size);

        // read from store
        {
            dmsv.read(
                range,
                DM::EMPTY_FILTER,
                createVecFloat32Column<Array>(
                    {{1.0, 2.0, 3.0}, {0.0, 0.0, 0.0}, {1.0, 2.0, 3.5}},
                    dmsv.vec_column_name,
                    dmsv.vec_column_id));
        }

        auto ann_query_info = DM::tests::DeltaMergeStoreVectorBase::annQueryInfoTopK({
            .top_k = 1,
            .column_id = dmsv.vec_column_id,
            .index_id = idx_id,
        });

        // read with ANN query
        {
            SCOPED_TRACE(fmt::format("after add vector index, read with ANN query 1"));
            ann_query_info->set_top_k(1);
            ann_query_info->set_ref_vec_f32(dmsv.encodeVectorFloat32({1.0, 2.0, 3.5}));

            auto filter = std::make_shared<DM::PushDownExecutor>(ann_query_info);

            dmsv.read(range, filter, createVecFloat32Column<Array>({{1.0, 2.0, 3.5}}));
        }

        // read with ANN query
        {
            SCOPED_TRACE(fmt::format("after add vector index, read with ANN query 2"));
            ann_query_info->set_top_k(1);
            ann_query_info->set_ref_vec_f32(dmsv.encodeVectorFloat32({1.0, 2.0, 3.8}));

            auto filter = std::make_shared<DM::PushDownExecutor>(ann_query_info);

            dmsv.read(range, filter, createVecFloat32Column<Array>({{1.0, 2.0, 3.5}}));
        }
    }

    // drop a vector index
    MockTiDB::instance().dropVectorIndexFromTable(db_name, "t1", idx_id);

    // sync schema, the VectorIndex in TableInfo is not get updated
    {
        refreshSchema();
        idx_infos = mustGetSyncedTable(t1_id)->getTableInfo().index_infos;
        ASSERT_EQ(idx_infos.size(), 1);
        for (const auto & idx : idx_infos)
        {
            if (idx.vector_index)
            {
                ASSERT_EQ(idx.vector_index->kind, vector_index->kind);
                ASSERT_EQ(idx.vector_index->dimension, vector_index->dimension);
                ASSERT_EQ(idx.vector_index->distance_metric, vector_index->distance_metric);
            }
        }
    }

    // sync table schema, the VectorIndex in TableInfo should be updated
    {
        refreshTableSchema(t1_id);
        idx_infos = mustGetSyncedTable(t1_id)->getTableInfo().index_infos;
        ASSERT_EQ(idx_infos.size(), 0);
    }
}
CATCH

TEST_F(SchemaSyncTest, SyncTableWithVectorIndexCase1)
try
{
    auto pd_client = global_ctx.getTMTContext().getPDClient();

    const String db_name = "mock_db";
    MockTiDB::instance().newDataBase(db_name);

    auto cols = ColumnsDescription({
        {"col1", typeFromString("Int64")},
        {"vec", typeFromString("Array(Float32)")},
    });
    auto t1_id = MockTiDB::instance().newTable(db_name, "t1", cols, pd_client->getTS(), "");
    refreshSchema();

    // The `StorageDeltaMerge` is created but `DeltaMergeStore` is not inited
    StorageDeltaMergePtr storage = std::static_pointer_cast<StorageDeltaMerge>(mustGetSyncedTable(t1_id));
    {
        // The `DeltaMergeStore` is not inited
        ASSERT_EQ(nullptr, storage->getStoreIfInited());
        auto stats = getLocalIndexesStatsFromStorage(storage);
        ASSERT_FALSE(stats.has_value());
    }

    // add a vector index
    IndexID idx_id = 11;
    auto vector_index = std::make_shared<const TiDB::VectorIndexDefinition>(TiDB::VectorIndexDefinition{
        .kind = tipb::VectorIndexKind::HNSW,
        .dimension = 3,
        .distance_metric = tipb::VectorDistanceMetric::L2,
    });
    MockTiDB::instance().addVectorIndexToTable(db_name, "t1", idx_id, cols.getAllPhysical().back(), 0, vector_index);

    // sync table schema, the VectorIndex in TableInfo should be updated
    refreshTableSchema(t1_id);
    {
        // The `DeltaMergeStore` is not inited
        ASSERT_EQ(nullptr, storage->getStoreIfInited());
        auto stats = getLocalIndexesStatsFromStorage(storage);
        ASSERT_TRUE(stats.has_value());
        ASSERT_EQ(stats->size(), 1);
        auto & s = (*stats)[0];
        ASSERT_EQ(s.index_id, idx_id);
        ASSERT_EQ(s.rows_delta_indexed, 0);
        ASSERT_EQ(s.rows_delta_not_indexed, 0);
        ASSERT_EQ(s.rows_stable_indexed, 0);
        ASSERT_EQ(s.rows_stable_not_indexed, 0);
    }

    auto tbl_info = mustGetSyncedTable(t1_id)->getTableInfo();
    auto idx_infos = tbl_info.index_infos;
    ASSERT_EQ(idx_infos.size(), 1);
    for (const auto & idx : idx_infos)
    {
        ASSERT_EQ(idx.id, idx_id);
        ASSERT_NE(idx.vector_index, nullptr);
        ASSERT_EQ(idx.vector_index->kind, vector_index->kind);
        ASSERT_EQ(idx.vector_index->dimension, vector_index->dimension);
        ASSERT_EQ(idx.vector_index->distance_metric, vector_index->distance_metric);
    }
}
CATCH

TEST_F(SchemaSyncTest, SyncTableWithVectorIndexCase2)
try
{
    auto pd_client = global_ctx.getTMTContext().getPDClient();

    const String db_name = "mock_db";
    MockTiDB::instance().newDataBase(db_name);

    // The table is created and vector index is added. After that, the table info is synced to TiFlash
    auto cols = ColumnsDescription({
        {"col1", typeFromString("Int64")},
        {"vec", typeFromString("Array(Float32)")},
    });
    auto t1_id = MockTiDB::instance().newTable(db_name, "t1", cols, pd_client->getTS(), "");
    IndexID idx_id = 11;
    auto vector_index = std::make_shared<const TiDB::VectorIndexDefinition>(TiDB::VectorIndexDefinition{
        .kind = tipb::VectorIndexKind::HNSW,
        .dimension = 3,
        .distance_metric = tipb::VectorDistanceMetric::L2,
    });
    MockTiDB::instance().addVectorIndexToTable(db_name, "t1", idx_id, cols.getAllPhysical().back(), 0, vector_index);

    // Synced with mock tidb, and create the StorageDeltaMerge instance
    refreshTableSchema(t1_id);
    {
        // The `DeltaMergeStore` is not inited
        StorageDeltaMergePtr storage = std::static_pointer_cast<StorageDeltaMerge>(mustGetSyncedTable(t1_id));
        ASSERT_EQ(nullptr, storage->getStoreIfInited());
        auto stats = getLocalIndexesStatsFromStorage(storage);
        ASSERT_TRUE(stats.has_value());
        ASSERT_EQ(stats->size(), 1);
        auto & s = (*stats)[0];
        ASSERT_EQ(s.index_id, idx_id);
        ASSERT_EQ(s.rows_delta_indexed, 0);
        ASSERT_EQ(s.rows_delta_not_indexed, 0);
        ASSERT_EQ(s.rows_stable_indexed, 0);
        ASSERT_EQ(s.rows_stable_not_indexed, 0);
    }


    auto tbl_info = mustGetSyncedTable(t1_id)->getTableInfo();
    auto idx_infos = tbl_info.index_infos;
    ASSERT_EQ(idx_infos.size(), 1);
    for (const auto & idx : idx_infos)
    {
        ASSERT_EQ(idx.id, idx_id);
        ASSERT_NE(idx.vector_index, nullptr);
        ASSERT_EQ(idx.vector_index->kind, vector_index->kind);
        ASSERT_EQ(idx.vector_index->dimension, vector_index->dimension);
        ASSERT_EQ(idx.vector_index->distance_metric, vector_index->distance_metric);
    }
}
CATCH

} // namespace DB::tests
