#pragma once

#include <Storages/SharedMergeTree/SharedMergeTreeAttempts.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Interpreters/Context_fwd.h>
#include <Common/CurrentMetrics.h>
#include <Common/Logger.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <atomic>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>


namespace zkutil
{
using ZooKeeperPtr = std::shared_ptr<ZooKeeper>;
}

namespace DB
{

struct StorageID;
struct ZooKeeperRetriesInfo;

/// The membership of one replica in its table: the Keeper session, the epoch and the readonly state.
///
/// A replica has either joined or is readonly for a reason. Each join takes a new epoch. When the session ends
/// or the epoch is closed, the replica becomes readonly and a background task joins again. If its name was
/// removed or taken, or if there is no healthy table at the path, it stays readonly until somebody acts:
/// joining on its own would undo a decision of the operator, or show the rows of another table.
class SharedMergeTreeSession
{
public:
    struct Identity
    {
        String zookeeper_name;
        String table_path;
        /// The path of the registry of all tables, see `shared_merge_tree_root_path`.
        String root;
        String replica;
        /// The UUIDs of the server and of the table, as 32 hex digits.
        String server;
        String table_uuid;
        String host;
    };

    /// The parts of a new table that only the storage knows.
    struct Definition
    {
        /// Only the fields that describe the object storage are used.
        SharedMergeTree::RegistryEntry location;
        UInt64 shards = 0;
        String metadata;
        String columns;
        /// Object storage has no transaction with Keeper, so this is called before the table is created there.
        std::function<void(const SharedMergeTree::TableObject &)> write_table_object;
        /// Called only if Keeper has never created a table with this object, so nothing can refer to it.
        std::function<void(const SharedMergeTree::TableObject &)> remove_table_object;
    };

    struct Joined
    {
        zkutil::ZooKeeperPtr keeper;
        std::shared_ptr<const SharedMergeTreeKeeper> table;
        SharedMergeTreeKeeper::JoinedEpoch epoch;
        /// The parts that this epoch writes.
        mutable SharedMergeTreeAttempts attempts;
    };
    using JoinedPtr = std::shared_ptr<const Joined>;

    /// How the storage takes part in joining.
    struct Callbacks
    {
        /// Throws if the definition or the disk of this server does not fit the table.
        std::function<void(const SharedMergeTreeKeeper::OpenResult &)> check_table;
        /// Reads the parts in the new epoch. Returns the number of the last entry of the log that they contain.
        std::function<Int64(const Joined &)> load;
        /// The parts that were loaded become the parts of the table. Called before anybody else gets the new epoch.
        std::function<void(const JoinedPtr &)> activate;
        /// `can_read` is false if other replicas do not have to keep the data of this one any more.
        std::function<void(bool can_read)> deactivate;
    };

    SharedMergeTreeSession(ContextPtr context_, const StorageID & table_id, Identity identity_, Callbacks callbacks_);
    ~SharedMergeTreeSession();

    /// For `CREATE`: creates the table if there is none, and joins it.
    void create(const Definition & definition, const ZooKeeperRetriesInfo & retries_info);

    /// Starts the background task. Returns after its first attempt to join, whether it succeeded or not.
    void start();

    /// Looks at the epoch as soon as possible, without waiting for its watch.
    void schedule();

    /// Stops the background task and removes the liveness node. The epoch stays open, and the next process takes
    /// the name back. Can be called repeatedly, also before `start`. Nothing starts again after that.
    void stop();

    /// For `DROP TABLE`, after `stop`: gives up the name. The last replica also drops the table. If the name
    /// does not belong to this table any more, nothing in Keeper changes.
    void leave(const std::function<void()> & check_cancelled);

    /// For `SYSTEM DROP REPLICA`: removes the name of another replica that is gone for good. It never drops the table.
    /// Returns false if there is no such name, and throws if that replica is connected.
    bool removeMember(const String & replica, const std::function<void()> & check_cancelled);

    /// The id of a new fence of this epoch. All fences take their numbers from here, so no two of them are the same.
    SharedMergeTree::AttemptID makeFence(const Joined & current);

    JoinedPtr tryGetJoined() const;
    /// Throws an exception with the reason if the replica is readonly.
    JoinedPtr getJoined() const;

    /// Empty if the replica has joined.
    String getReadonlyReason() const;
    time_t getReadonlyStartTime() const;

    const Identity & getIdentity() const { return identity; }

private:
    using OpenResult = SharedMergeTreeKeeper::OpenResult;
    using JoinMode = SharedMergeTreeKeeper::JoinMode;

    zkutil::ZooKeeperPtr getKeeper() const;
    OpenResult open(zkutil::ZooKeeper & keeper) const;

    /// An attempt to create the table that did not succeed, or for which the reply was lost.
    struct UnfinishedCreation
    {
        SharedMergeTreeKeeper::Creation creation;
        std::unique_ptr<SharedMergeTreeKeeper> table = {};
        /// Set before it is written to object storage.
        std::optional<SharedMergeTree::TableObject> object = {};
    };

    void createOrJoin(
        const Definition & definition, std::optional<UnfinishedCreation> & unfinished, const std::function<void()> & check_cancelled);
    /// Returns also if another replica was faster.
    void createTable(
        zkutil::ZooKeeper & keeper, const Definition & definition, std::optional<UnfinishedCreation> & unfinished) const;
    /// After this the attempt cannot take effect any more, or it already has.
    void resolve(zkutil::ZooKeeper & keeper, const Definition & definition, std::optional<UnfinishedCreation> & unfinished) const;
    /// Observe an epoch without a connection for the timeout plus one sign period. Return false on a reconnect.
    /// A brief connection changes the child version. A sign of life without a connection changes the version of `alive`.
    /// Pass both versions from before the wait into the next request. Start again if the session expires.
    static bool staysInactive(
        zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, const String & epoch, UInt64 timeout_ms,
        const std::function<void()> & check_cancelled);

    /// Two processes can have the same identity, for example after a server was copied. If each took the name back from the
    /// other one, this would never end. So the first look at the name goes by the identity, and from then on the name must
    /// have the epoch that was found then, or one that this process has tried to create.
    bool mayTakeBack(const String & epoch);

    /// Waits for one timeout of a session until the epoch has no connection. Returns false if it still has one then.
    static bool waitForDisconnect(
        zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, const String & epoch, UInt64 timeout_ms,
        const std::function<void()> & check_cancelled);
    String describeOtherOwner(zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, const String & epoch) const;

    /// Returns why the replica must stay readonly, or nothing if it has joined.
    std::optional<String> attach();
    void join(const zkutil::ZooKeeperPtr & keeper, OpenResult opened, JoinMode mode, std::optional<SharedMergeTreeKeeper::Observation> observation = {});

    void run();
    /// The liveness node is removed only together with a check that the epoch is still the one of this process.
    void removeLivenessNode(
        zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, const SharedMergeTreeKeeper::JoinedEpoch & epoch) const;
    /// The same if it is not known whether the epoch was created. `record` is what the request would have stored.
    void removeUnconfirmedLivenessNode(
        zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, const String & epoch, const SharedMergeTree::Epoch & record) const;
    void setJoined(JoinedPtr joined_);
    void setReadonly(const String & reason, bool can_read);

    SharedMergeTree::LogEntry closeEntry(const String & author, UInt64 fence, const String & closed) const;

    const ContextPtr context;
    const Identity identity;
    const Callbacks callbacks;
    const LoggerPtr log;
    /// A table in a database without UUIDs cannot be told apart from another one, so it never joins.
    const bool has_uuid;

    mutable std::mutex mutex;
    JoinedPtr joined;
    String readonly_reason;
    time_t readonly_start_time = 0;
    std::optional<CurrentMetrics::Increment> readonly_metric;

    /// The number for the next entry that an own epoch writes without a block number. Joining uses 0.
    std::atomic<UInt64> next_fence = 1;

    /// Set once the first attempt to join has ended.
    std::condition_variable first_attempt;
    bool attempted = false;
    bool stopped = false;

    /// These are used by `create`, by the task, which starts later, and by `leave`, after the task has ended.
    ///
    /// The epochs that this process has tried to create. They are its own, also if the reply was lost.
    UnorderedSetWithMemoryTracking<String> own_epochs;
    /// The epoch that the name had at the first look. It can be the own one from before a restart, or the one of a copy.
    String found_epoch;
    size_t failures = 0;
    BackgroundSchedulePoolTaskHolder task;
};

}
