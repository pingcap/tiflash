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

#pragma once

#include <RaftStoreProxyFFI/ProxyFFI.h>
#include <Storages/DeltaMerge/DeltaMergeInterfaces.h>
#include <Storages/KVStore/Decode/DecodedTiKVKeyValue.h>
#include <Storages/KVStore/Decode/RegionTable_fwd.h>
#include <Storages/KVStore/MultiRaft/RegionData.h>
#include <Storages/KVStore/MultiRaft/RegionMeta.h>
#include <Storages/KVStore/MultiRaft/RegionSerde.h>
#include <Storages/KVStore/Region_fwd.h>
#include <common/logger_useful.h>

#include <shared_mutex>

namespace kvrpcpb
{
class ReadIndexResponse;
class ReadIndexRequest;
} // namespace kvrpcpb

namespace DB
{
namespace RegionBench
{
struct DebugRegion;
} // namespace RegionBench

namespace tests
{
class KVStoreTestBase;
class RegionKVStoreOldTest;
class RegionKVStoreTest;
} // namespace tests


struct RaftCommandResult;
class KVStore;
class RegionTable;
class RegionRaftCommandDelegate;
class KVStoreTaskLock;
class TMTContext;
struct WriteCmdsView;
enum class EngineStoreApplyRes : uint32_t;
struct SSTViewVec;
struct TiFlashRaftProxyHelper;
class RegionMockTest;
struct ReadIndexResult;
enum class RaftstoreVer : uint8_t;
class RegionTaskLock;

/// Store all kv data of one region. Including 'write', 'data' and 'lock' column families.
class Region : public std::enable_shared_from_this<Region>
{
public:
    const static UInt32 CURRENT_VERSION;

    static const auto PutFlag = RecordKVFormat::CFModifyFlag::PutFlag;
    static const auto DelFlag = RecordKVFormat::CFModifyFlag::DelFlag;

    class CommittedScanner : private boost::noncopyable
    {
    public:
        explicit CommittedScanner(const RegionPtr & region_, bool use_lock, bool need_value);

        bool hasNext();
        RegionDataReadInfo next();

        RegionData::LockInfoPtr getLockInfo(const RegionLockReadQuery & query) { return region->getLockInfo(query); }

        size_t writeMapSize() const { return write_map_size; }

    private:
        bool tryNext();

    private:
        RegionPtr region;
        std::shared_lock<std::shared_mutex> lock; // A shared_lock so that we can concurrently read committed data.
        std::optional<RegionDataReadInfo> peeked;
        bool need_val;
        // In raftstore v2, snapshot sent to TiFlash may contains extra keys which are from newer raft log entries than the snapshot claimed `snapshot_index`.
        // We treat this as a soft error. Some validations may be performed elsewhere instead of blocking the main process.
        bool hard_error;

        size_t write_map_size = 0;
        RegionData::ConstWriteCFIter write_map_it;
        RegionData::ConstWriteCFIter write_map_it_end;
    };

    class CommittedRemover : private boost::noncopyable
    {
    public:
        explicit CommittedRemover(const RegionPtr & region_, bool use_lock = true)
            : region(region_)
        {
            if (use_lock)
                lock = std::unique_lock<std::shared_mutex>(region_->mutex);
        }

        bool remove(const RegionWriteCFData::Key & key)
        {
            auto & write_cf_data = region->data.writeCF().getDataMut();
            if (auto it = write_cf_data.find(key); it != write_cf_data.end())
            {
                region->removeDataByWriteIt(it);
                return true;
            }
            return false;
        }

    private:
        RegionPtr region;
        std::unique_lock<std::shared_mutex> lock; // A unique_lock so that we can safely remove committed data.
    };

public: // Simple Read and Write
    explicit Region(RegionMeta && meta_, const TiFlashRaftProxyHelper *);
    Region(const Region &) = delete;
    Region() = delete;
    ~Region();

    void insertDebug(const std::string & cf, TiKVKey && key, TiKVValue && value, DupCheck mode = DupCheck::Deny);
    void insertFromSnap(
        TMTContext & tmt,
        ColumnFamilyType type,
        TiKVKey && key,
        TiKVValue && value,
        DupCheck mode = DupCheck::Deny);
    void insertFromSnap(
        TMTContext & tmt,
        const std::string & cf,
        TiKVKey && key,
        TiKVValue && value,
        DupCheck mode = DupCheck::Deny);
    void removeDebug(const std::string & cf, const TiKVKey & key);

    // Directly drop all data in this Region object.
    void clearAllData();

    void mergeDataFrom(const Region & other);

    // Assign data and meta by moving from `new_region`.
    void assignRegion(Region && new_region);

public: // Stats
    RegionID id() const;
    ImutRegionRangePtr getRange() const;

    std::string getDebugString() const;
    std::string toString(bool dump_status = true) const;

    RegionMeta & mutMeta() { return meta; }
    const RegionMeta & getMeta() const { return meta; }
    const RegionData & getData() const { return data; }

    bool isPendingRemove() const;
    void setPendingRemove();
    raft_serverpb::PeerState peerState() const;

    bool isMerging() const;
    void setStateApplying();

    // Payload size in RegionData, show how much data flows in/out of the Region.
    size_t dataSize() const;
    // How much memory the Region consumes.
    size_t totalSize() const;
    size_t writeCFCount() const;
    std::string dataInfo() const;

    UInt64 lastRestartLogApplied() const;
    UInt64 lastCompactLogApplied() const;
    void setLastCompactLogApplied(UInt64 new_value) const;
    void updateLastCompactLogApplied(const RegionTaskLock &) const;

    // Return <last_eager_truncated_index, applied_index> of this Region
    std::pair<UInt64, UInt64> getRaftLogEagerGCRange() const;
    void updateRaftLogEagerIndex(UInt64 new_truncate_index);

    static size_t writePersistExtension(
        UInt32 & cnt,
        WriteBuffer & wb,
        MaybeRegionPersistExtension ext_type,
        const char * data,
        UInt32 size);
    std::tuple<size_t, UInt64> serialize(WriteBuffer & buf) const;
    static RegionPtr deserialize(ReadBuffer & buf, const TiFlashRaftProxyHelper * proxy_helper = nullptr);
    std::tuple<size_t, UInt64> serializeImpl(
        UInt32 binary_version,
        UInt32 expected_extension_count,
        std::function<size_t(UInt32 &, WriteBuffer &)> extra_handler,
        WriteBuffer & buf) const;
    static RegionPtr deserializeImpl(
        UInt32 current_version,
        std::function<bool(UInt32, ReadBuffer &, UInt32)> extra_handler,
        ReadBuffer & buf,
        const TiFlashRaftProxyHelper * proxy_helper = nullptr);

    friend bool operator==(const Region & region1, const Region & region2)
    {
        std::shared_lock<std::shared_mutex> lock1(region1.mutex);
        std::shared_lock<std::shared_mutex> lock2(region2.mutex);

        return region1.meta == region2.meta && region1.data == region2.data;
    }

    // Requires RegionMeta's lock
    UInt64 appliedIndex() const;
    // Requires RegionMeta's lock
    UInt64 appliedIndexTerm() const;
    void notifyApplied() { meta.notifyAll(); }
    // Export for tests.
    void setApplied(UInt64 index, UInt64 term);

    RegionVersion version() const;
    RegionVersion confVer() const;

    TableID getMappedTableID() const { return mapped_table_id; }
    KeyspaceID getKeyspaceID() const { return keyspace_id; }
    KeyspaceTableID getKeyspaceTableID() const { return KeyspaceTableID{keyspace_id, mapped_table_id}; }

    /// get approx rows, bytes info about mem cache.
    std::pair<size_t, size_t> getApproxMemCacheInfo() const;
    void cleanApproxMemCacheInfo() const;

    // Cache the cluster version on the startup thread after the proxy helper is registered.
    static void initClusterRaftstoreVer(const TiFlashRaftProxyHelper &);
#ifdef DBMS_PUBLIC_GTEST
    static void resetClusterRaftstoreVerForTest();
#endif
    RaftstoreVer getClusterRaftstoreVer();
    RegionData::OrphanKeysInfo & orphanKeysInfo() { return data.orphan_keys_info; }
    const RegionData::OrphanKeysInfo & orphanKeysInfo() const { return data.orphan_keys_info; }

    // Bind a region to a RegionTable. It could not be bound to another table any more.
    // All memory changes to this region would reflect to the binded table.
    void setRegionTableCtx(RegionTableCtxPtr ctx) const;
    RegionTableCtxPtr getRegionTableCtx() const { return data.getRegionTableCtx(); }
    RegionTableCtxPtr resetRegionTableCtx() const { return data.resetRegionTableCtx(); }
    size_t getRegionTableSize() const { return data.getRegionTableSize(); }
    bool getRegionTableWarned() const { return data.getRegionTableWarned(); }
    bool setRegionTableWarned(bool desired) const { return data.setRegionTableWarned(desired); }
    void resetWarnMemoryLimitByTable() const;
    void maybeWarnMemoryLimitByTable(TMTContext & tmt, const char * from);

public: // Raft Read and Write
    CommittedScanner createCommittedScanner(bool use_lock, bool need_value);
    CommittedRemover createCommittedRemover(bool use_lock = true);

    // Check if we can read by this index.
    bool checkIndex(UInt64 index) const;
    // Return <WaitIndexStatus, time cost(seconds)> for wait-index.
    std::tuple<WaitIndexStatus, double> waitIndex(
        UInt64 index,
        UInt64 timeout_ms,
        std::function<bool(void)> && check_running,
        const LoggerPtr & log);

    RegionMetaSnapshot dumpRegionMetaSnapshot() const;

    void tryCompactionFilter(Timestamp safe_point);

    RegionRaftCommandDelegate & makeRaftCommandDelegate(const KVStoreTaskLock &);
    metapb::Region cloneMetaRegion() const;
    const metapb::Region & getMetaRegion() const;
    raft_serverpb::MergeState cloneMergeState() const;
    const raft_serverpb::MergeState & getMergeState() const;

    std::pair<EngineStoreApplyRes, DM::WriteResult> handleWriteRaftCmd(
        const WriteCmdsView & cmds,
        UInt64 index,
        UInt64 term,
        TMTContext & tmt);

    std::shared_ptr<const TiKVValue> getLockByKey(const TiKVKey & key) { return data.getLockByKey(key); }
    UInt64 getSnapshotEventFlag() const { return snapshot_event_flag; }

    // IngestSST will first be applied to the `temp_region`, then we need to
    // copy the key-values from `temp_region` and move forward the `index` and `term`
    void finishIngestSSTByDTFile(RegionPtr && temp_region, UInt64 index, UInt64 term);

    // Methods to handle orphan keys under raftstore v2.
    void beforePrehandleSnapshot(uint64_t region_id, std::optional<uint64_t> deadline_index);
    void afterPrehandleSnapshot(int64_t ongoing);
    void observeLearnerReadEvent(Timestamp read_tso) const;
    Timestamp getLastObservedReadTso() const;

private:
    friend class RegionRaftCommandDelegate;
    friend class RegionMockTest;
    friend class tests::KVStoreTestBase;
    friend class tests::RegionKVStoreOldTest;
    friend class tests::RegionKVStoreTest;
    friend struct RegionBench::DebugRegion;

private:
    // Private methods no need to lock mutex, normally

    // Returns the size of data change(inc or dec)
    RegionDataMemDiff doInsert(ColumnFamilyType type, TiKVKey && key, TiKVValue && value, DupCheck mode);
    void doRemove(ColumnFamilyType type, const TiKVKey & key);

    std::optional<RegionDataReadInfo> readDataByWriteIt(
        const RegionData::ConstWriteCFIter & write_it,
        bool need_value,
        bool hard_error);
    RegionData::WriteCFIter removeDataByWriteIt(const RegionData::WriteCFIter & write_it);

    RegionData::LockInfoPtr getLockInfo(const RegionLockReadQuery & query) const;

    RegionPtr splitInto(RegionMeta && meta);
    void setPeerState(raft_serverpb::PeerState state);

private:
    // Modification to data or meta requires this mutex.
    mutable std::shared_mutex mutex;
    RegionData data;
    RegionMeta meta;
    // Eager truncated index that is used for eager RaftLog GC Task
    UInt64 eager_truncated_index;

    LoggerPtr log;

    // As the placement-rules created for TiFlash, the Region peers
    // in TiFlash must and only response to one <keyspace, table_id>
    // The keyspace_id, table_id this region is belong to
    const KeyspaceID keyspace_id;
    const TableID mapped_table_id;

    std::atomic<UInt64> snapshot_event_flag{1};
    const TiFlashRaftProxyHelper * proxy_helper{nullptr};
    // Applied index since last persistence. Including all admin cmd.
    mutable std::atomic<UInt64> last_compact_log_applied{0};
    // Applied index since last restart. Should only be set after restart.
    UInt64 last_restart_log_applied{0};
    mutable std::atomic<size_t> approx_mem_cache_rows{0};
    mutable std::atomic<size_t> approx_mem_cache_bytes{0};
    mutable std::atomic<Timestamp> last_observed_read_tso{0};
};

class RegionRaftCommandDelegate
    : public Region
    , private boost::noncopyable
{
public:
    /// Only after the task mutex of KVStore is locked, region can apply raft command.
    void handleAdminRaftCmd(
        const raft_cmdpb::AdminRequest &,
        const raft_cmdpb::AdminResponse &,
        UInt64,
        UInt64,
        const KVStore &,
        RegionTable &,
        RaftCommandResult &);
    const RegionRangeKeys & getRange();
    UInt64 appliedIndex();

    RegionRaftCommandDelegate() = delete;

private:
    friend class tests::KVStoreTestBase;

    Regions execBatchSplit(
        const raft_cmdpb::AdminRequest & request,
        const raft_cmdpb::AdminResponse & response,
        UInt64 index,
        UInt64 term);
    void execChangePeer(
        const raft_cmdpb::AdminRequest & request,
        const raft_cmdpb::AdminResponse & response,
        UInt64 index,
        UInt64 term);
    void execPrepareMerge(
        const raft_cmdpb::AdminRequest & request,
        const raft_cmdpb::AdminResponse & response,
        UInt64 index,
        UInt64 term);
    RegionID execCommitMerge(
        const raft_cmdpb::AdminRequest & request,
        const raft_cmdpb::AdminResponse & response,
        UInt64 index,
        UInt64 term,
        const KVStore & kvstore,
        RegionTable & region_table);
    void execRollbackMerge(
        const raft_cmdpb::AdminRequest & request,
        const raft_cmdpb::AdminResponse & response,
        UInt64 index,
        UInt64 term);
};

kvrpcpb::ReadIndexRequest GenRegionReadIndexReq(const Region & region, UInt64 start_ts = 0);

} // namespace DB
