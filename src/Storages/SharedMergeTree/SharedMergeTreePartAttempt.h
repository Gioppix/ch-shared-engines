#pragma once

#include <Storages/SharedMergeTree/PartRecord.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>
#include <Common/Logger_fwd.h>
#include <Common/ObjectStorageKey.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <boost/noncopyable.hpp>

#include <functional>
#include <memory>
#include <mutex>


namespace DB
{

class DiskObjectStorage;
using DiskObjectStoragePtr = std::shared_ptr<DiskObjectStorage>;
class IDisk;
class IMergeTreeDataPart;

/// The directories in which parts of a table are written now. The overlay disk asks here for the key of each new object.
class SharedMergeTreePartDirectories
{
public:
    SharedMergeTreePartDirectories(String table_directory_, String key_prefix_);

    /// Every object belongs to an attempt, so this throws outside of the directories of open attempts.
    ObjectStorageKey createKey(const std::string & path);
    /// The files that are needed to open a part get no objects of their own. They go into its manifest.
    static size_t getMaxInlineBytes(const std::string & path);

private:
    friend class SharedMergeTreePartAttempt;
    friend class SharedMergeTreePartDirectoriesTest;

    struct Writer
    {
        SharedMergeTree::AttemptID id;
        String incarnation;
        UInt64 shards = 0;
        /// The full key of each object. Its index is the number in the key.
        VectorWithMemoryTracking<String> keys;
    };
    using WriterPtr = std::shared_ptr<Writer>;

    /// Returns false, and adds nothing, if another new part uses one of the directories.
    bool tryAdd(const Strings & directories, const WriterPtr & writer);
    /// Leaves out a directory that belongs to another writer by now. An attempt releases them as soon as its outcome is known, and a merge
    /// that is tried again uses the same names, maybe before the first attempt is destroyed.
    void remove(const Strings & directories, const WriterPtr & writer);
    String createKey(Writer & writer);
    String createKeyUnlocked(Writer & writer);
    VectorWithMemoryTracking<String> getKeys(const Writer & writer) const;

    const String table_directory;
    const String key_prefix;
    mutable std::mutex mutex;
    UnorderedMapWithMemoryTracking<String, WriterPtr> writers;
};

/// The objects of one new part, from the first write until the outcome of its commit is known.
///
/// It must be created before the part and destroyed after it: the destructor deletes the objects if they were never sent to
/// Keeper, and until the part is destroyed, uploads can still be running.
class SharedMergeTreePartAttempt : private boost::noncopyable
{
public:
    /// `kind` is the letter in the uid. `directories` are the names of all temporary directories that the part can get. `on_discard` is
    /// called after the marks of the epoch can have changed because of a discarded part.
    /// Returns nothing if another attempt of this server still uses one of the directories.
    static std::unique_ptr<SharedMergeTreePartAttempt> tryStart(
        const std::shared_ptr<SharedMergeTreePartDirectories> & part_directories, DiskObjectStoragePtr disk,
        SharedMergeTreeSession::JoinedPtr joined, char kind, const Strings & directories, std::function<void()> on_discard, LoggerPtr log);
    ~SharedMergeTreePartAttempt();

    const String & uid() const { return id_string; }
    /// The part belongs to this epoch and cannot be committed under another one.
    const SharedMergeTreeSession::Joined & getJoined() const { return *joined; }

    /// Has to be called before the archives of the part and of its projections are written. Their beginnings are kept in memory,
    /// because the record has a hash of them.
    void keepSmallFiles(IMergeTreeDataPart & part, UInt64 max_bytes);

    /// The record of the finished part under its final name, with the hash of the TTLs that was set in the part. For a part with full storage, this
    /// writes the manifest. An inserted part with packed storage gets one too if it has more than one object and the table can be recovered
    /// without Keeper.
    ///
    /// `source` is the record of the part that was mutated. A mutation makes hard links to the files that it does not change, so
    /// before this, `copySharedObjects` has to be called. `min_metadata_version` is the one of the last `ALTER` that the part has
    /// behind it now, also if that `ALTER` had nothing to change in it.
    ///
    /// With `is_copy`, the files were copied from a part of another table, so `keepSmallFiles` has seen nothing, and the beginnings of the
    /// archives are read.
    SharedMergeTree::PartRecord makeRecord(
        IMergeTreeDataPart & part, const SharedMergeTree::PartRecord * source = nullptr, Int32 min_metadata_version = 0, bool is_copy = false);

    /// The objects of another part are deleted when that part is gone. So this copies every object of the finished part that does not
    /// belong to it, inside the object storage, and lets the part use the copies. Nobody else may use the part yet.
    void copySharedObjects(IMergeTreeDataPart & part);

    /// After `makeRecord`. Throws if a server could not open the part, as far as that is known without a request to object storage. For a
    /// part that replaces others: when their data is deleted, it is the only copy.
    void checkPart(IMergeTreeDataPart & part) const;
    /// The record of a part, live or detached, that has the rows of `source` and uses its objects. It has none of its own.
    SharedMergeTree::PartRecord makeClone(const SharedMergeTree::PartRecord & source) const;
    /// The same for a part that is attached under a new name. The block numbers that are stored in it do not count any more. For
    /// a part with full storage only the manifest can say so, so this writes a new one. `manifest` is the one of `source`.
    SharedMergeTree::PartRecord makeAttached(
        const SharedMergeTree::PartRecord & source, const String & name, SharedMergeTree::Manifest manifest);

    /// After `makeRecord`, for the log entry: the bytes that the metadata hash covers. With them, a replica opens a packed part
    /// without a request to object storage. Returns nothing if they are longer than `max_bytes` or the limit of an entry.
    std::optional<String> takeSmallFiles();

    /// Directly before a request is sent. From here on nothing is deleted, unless `discard` is called. Another request can be sent
    /// as soon as it is proven that the last one is not in the log and never will be.
    void setSent();
    /// The log entry names this attempt, but adds no part: the merge has left no rows. So the objects are deleted after the commit.
    void setAddsNothing() { adds_nothing = true; }
    void setCommitted();
    /// The session that has sent a request is over, and another one has to say whether it was committed. If that one says no, this is final
    /// for the table, but Keeper can have started with an older copy of its data in between. Then others can have read the entry before,
    /// and a delta that names the part can still arrive in the object storage. So the objects stay, also if a later request is refused.
    void setReplyLost() { is_reply_lost = true; }
    /// The part was never sent, or Keeper has definitely refused it. The uid is never used again. Deletes the objects, except after
    /// `setReplyLost`: then a sweep deletes them if no part has them.
    void discard() noexcept;

private:
    /// The writer is in the list of directories already.
    SharedMergeTreePartAttempt(
        std::shared_ptr<SharedMergeTreePartDirectories> directories_, DiskObjectStoragePtr disk_,
        SharedMergeTreeSession::JoinedPtr joined_, char kind, const Strings & writing_directories_, std::function<void()> on_discard_, LoggerPtr log_,
        SharedMergeTreePartDirectories::WriterPtr writer_);

    /// Returns the bytes of the object.
    String writeManifest(const SharedMergeTree::Manifest & manifest, SharedMergeTree::PartRecord & record);
    void deleteObjects();

    enum class State
    {
        Writing,
        Sent,
        Committed,
        Discarded,
    };

    const std::shared_ptr<SharedMergeTreePartDirectories> directories;
    const DiskObjectStoragePtr disk;
    const SharedMergeTreeSession::JoinedPtr joined;
    const Strings writing_directories;
    const std::function<void()> on_discard;
    const LoggerPtr log;
    SharedMergeTreePartDirectories::WriterPtr writer;
    String id_string;
    size_t max_bytes_of_small_files = 0;
    /// The beginning of the archive up to `metadata_end`, or the manifest of a part with full storage.
    String small_files;
    State state = State::Writing;
    bool adds_nothing = false;
    /// Of any request, not only of the last one.
    bool is_reply_lost = false;
    /// The files of the part, relative to its directory, that are copies.
    UnorderedSetWithMemoryTracking<String> copied_files;
};

using SharedMergeTreePartAttemptPtr = std::unique_ptr<SharedMergeTreePartAttempt>;

/// The record of a finished part whose files were copied by somebody else, without its uid and its objects.
SharedMergeTree::PartRecord describeCopiedPart(IMergeTreeDataPart & part, const IDisk & disk);

}
