#pragma once

#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>


namespace DB
{

/** The registration of a table that was dropped by its last replica, in `<root>/dropped_tables/<incarnation>`. It exists until all objects
  * of the table are deleted, so any server can go on with that, also if the one that has dropped the table is gone.
  *
  * Only the requests to Keeper. `SharedMergeTreeDroppedTablesCleaner` lists and deletes the objects.
  */
class SharedMergeTreeDroppedTable
{
public:
    using UIDs = SharedMergeTreeKeeper::UIDs;
    using Lease = SharedMergeTreeKeeper::Lease;

    /// Says whether an incarnation that is not in `<root>/tables` has given up its references for good, see `hasGivenUpReferences`.
    using HasGivenUp = std::function<bool(const String & incarnation, bool is_registered)>;

    /// `node` is the one that was read, and `registry` its content. `root_id` is the content of `<root>/id`. Throws if they do not belong
    /// together or to this root.
    SharedMergeTreeDroppedTable(
        const String & root, const String & root_id_, const String & incarnation, const SharedMergeTree::RegistryEntry & registry_,
        const Coordination::Stat & node);

    static String listPath(const String & root);
    static Strings list(zkutil::ZooKeeper & keeper, const String & root);

    const SharedMergeTree::RegistryEntry & getRegistry() const { return registry; }
    /// By the clock of Keeper, in milliseconds.
    Int64 getDropTime() const { return ctime; }
    String path() const;

    /// Whether `T/dropping-<incarnation>` is still there. Then whoever has dropped the table has not finished, and its records can still
    /// hold references to other tables.
    bool isRecordLeft(zkutil::ZooKeeper & keeper) const;
    /// Removes the rest of `T`. Its parents stay, because only the server that has the table knows whom they belong to.
    void finishDrop(zkutil::ZooKeeper & keeper, const std::function<void()> & check_cancelled) const;
    /// The default path of a table has its UUID in a parent. Removes the parents of `table_path` up to and including `owned`, which is
    /// `TableZnodeInfo::path_prefix_for_drop`, as long as they are empty. None if `owned` is the table itself.
    static void removeEmptyParents(zkutil::ZooKeeper & keeper, const String & table_path, const String & owned);

    /// The ephemeral child `cleaner`. As for a table, it only saves double work, and its `ctime` is the time of Keeper.
    /// Returns nothing if it has just disappeared.
    std::optional<Lease> takeLease(zkutil::ZooKeeper & keeper, const String & holder) const;
    std::optional<Lease> renewLease(zkutil::ZooKeeper & keeper, const String & holder, const Lease & lease) const;
    void removeLease(zkutil::ZooKeeper & keeper, const Lease & lease) const;

    /// Which of the uids no other table uses. Nobody can begin to use them later: a new reference needs a record that uses the uid
    /// already, and such a record has a reference, too. The objects must have been listed before the call. Releases the references
    /// that the dropped table held itself, and those of tables that have given them up. Throws if the table is not completely dropped.
    /// `last_incarnation` is the one of `RecoveryRight`, see `checkIsKnown`.
    UIDs findUnused(
        zkutil::ZooKeeper & keeper, const UIDs & uids, const HasGivenUp & has_given_up, const std::optional<String> & last_incarnation) const;

    /// Throws if this Keeper has never had the table that goes on with this one, because then it does not have its references either. They are
    /// older than its registration, so whoever reads them after this sees all of them.
    void checkIsKnown(zkutil::ZooKeeper & keeper, const std::optional<String> & last_incarnation) const;

    /// Registers other incarnations whose objects this side has to delete, too, as long as this one is registered. Those that are
    /// registered already stay as they are.
    void registerOthers(zkutil::ZooKeeper & keeper, const VectorWithMemoryTracking<SharedMergeTree::RegistryEntry> & others) const;
    /// The same with the proof of the caller, at the beginning of each request.
    static void registerOthers(
        zkutil::ZooKeeper & keeper, const String & root, const Coordination::Requests & proof,
        const VectorWithMemoryTracking<SharedMergeTree::RegistryEntry> & others);

    /// Before anything is deleted that a living table needs. Throws if the table is not completely dropped or anything is not the one
    /// that was registered.
    void checkIsDropped(zkutil::ZooKeeper & keeper) const;

    /// When no object is left. Returns false if the lease is not the own one any more.
    bool remove(zkutil::ZooKeeper & keeper, const Lease & lease) const;

private:
    String leasePath() const { return path() + "/cleaner"; }
    String referencesPath(const String & uid) const { return root + "/refs/" + uid; }
    Coordination::RequestPtr checkNode() const;

    const String root;
    const String root_id;
    const SharedMergeTree::RegistryEntry registry;
    const Int64 czxid;
    const Int64 ctime;
};

}
