#pragma once

#include <Storages/SharedMergeTree/RecoveryChain.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Common/Logger_fwd.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>

#include <functional>
#include <optional>


namespace DB
{

/** `SYSTEM RESTORE REPLICA` for a table that Keeper has lost: makes a new table at the same path from what the object storage has, see
  * "Recovery" in `RECOVERY.md`. The parts keep their objects, and the new table refers to them.
  *
  * Any number of servers can do this at the same time, and each of them can stop anywhere. So nothing is remembered between two steps
  * except in Keeper and in the object storage. The object `end` of the lost table decides whether the attempt counts. Until then,
  * another Keeper can recover the same table, and then this attempt removes what it has built.
  */
class SharedMergeTreeRestore
{
public:
    struct Callbacks
    {
        std::function<zkutil::ZooKeeperPtr()> get_keeper;
        /// The objects of an incarnation, of all tables that had a path in Keeper, and of all tables of a root.
        std::function<SharedMergeTreeRecoveryObjects(const String &)> get_recovery_objects;
        std::function<SharedMergeTreeRecoveryObjects(const String &)> get_recovery_index;
        std::function<SharedMergeTreeRecoveryObjects(const String &)> get_root_objects;
        /// Copies the inserts of the lost table that are newer than its state into the new one, under uids of the epoch. Returns the records for
        /// `makeRecoveredState`. Those from an earlier recovery are in `lost`, and it marks them if the client has repeated them since.
        std::function<VectorWithMemoryTracking<SharedMergeTree::PartRecord>(
            SharedMergeTree::FoldedState & lost, const SharedMergeTree::Recovering & reservation, const String & epoch)> copy_uncertain_inserts;
        /// Called between all steps.
        std::function<void()> check_cancelled;
    };

    struct Target
    {
        String table_path;
        String root;
        String replica;
        /// Only the object storage in it is used.
        SharedMergeTree::RegistryEntry location;
        /// Do not look whether the lost table seems to be in use under another Keeper.
        bool is_forced = false;
    };

    SharedMergeTreeRestore(Target target_, Callbacks callbacks_, LoggerPtr log_);

    /// Returns when the path is not free and nothing is being recovered there. Usually it has the recovered table, but the caller has to
    /// look. Throws if there is nothing to recover, or if another Keeper was faster.
    void run(const ZooKeeperRetriesInfo & retries_info);

private:
    using Reservation = SharedMergeTreeKeeper::Reservation;

    /// Returns true at the end. Otherwise something has changed, and the next look at the path decides how to go on.
    bool goOn(zkutil::ZooKeeper & keeper);
    void reserve(zkutil::ZooKeeper & keeper);
    SharedMergeTreeKeeper::OpenState look(zkutil::ZooKeeper & keeper) const;
    /// The only incarnation with this path that can be recovered.
    SharedMergeTree::TableObject findSource() const;
    void checkNotInUse(zkutil::ZooKeeper & keeper, const SharedMergeTree::TableObject & source) const;
    /// Throws if this version does not know everything that the lost table uses, or if an object of its state is damaged. Then nothing has
    /// been changed yet: a newer server can recover it, and it goes on if its old Keeper comes back.
    void checkCanRead(const SharedMergeTree::TableObject & source);

    /// From here on, nothing can be committed or deleted in the lost table. Returns nothing if it has turned its recovery off.
    std::optional<UInt64> closeGeneration(zkutil::ZooKeeper & keeper, const SharedMergeTree::TableObject & source) const;
    void announce(const Reservation & reservation, const SharedMergeTree::TableObject & source) const;
    /// The state with which the new table begins, whichever worker has written it. Returns nothing if the reservation has gone.
    std::optional<SharedMergeTree::FirstState> fixState(
        zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, const Reservation & reservation,
        const SharedMergeTree::TableObject & source, UInt64 generation) const;
    /// Removes everything that the attempt has in Keeper.
    [[noreturn]] void giveUp(zkutil::ZooKeeper & keeper, const Reservation & reservation, int code, const String & reason) const;

    const Target target;
    const Callbacks callbacks;
    const LoggerPtr log;
    /// Its request can still arrive.
    std::optional<SharedMergeTreeKeeper::Creation> unfinished;
    /// The incarnation for which `checkCanRead` has passed.
    String readable_source;
};

}
