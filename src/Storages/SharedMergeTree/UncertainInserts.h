#pragma once

#include <Storages/SharedMergeTree/PartRecord.h>
#include <Common/Logger_fwd.h>
#include <Common/MapWithMemoryTracking.h>

#include <atomic>
#include <ctime>
#include <functional>
#include <memory>
#include <optional>


namespace DB
{
class IObjectStorage;
using ObjectStoragePtr = std::shared_ptr<IObjectStorage>;
}

namespace DB::SharedMergeTree
{

struct TableState;

/// Where the data of a table is.
struct DataLocation
{
    ObjectStoragePtr storage;
    /// The one of the disk.
    String key_prefix;
    String incarnation;
    UInt64 shards = 0;

    String getPath(const String & uid, UInt64 number) const;
};

/// An insert that is newer than the state of a lost table: it can have been acknowledged, or it has failed. See "Uncertain inserts" in
/// `RECOVERY.md`.
struct UncertainInsert
{
    String uid;
    /// Its epoch in the state.
    bool is_epoch_closed = false;
    /// When its newest object was written, by the clock of the object storage.
    time_t written = 0;
    /// The sizes of its objects by their numbers.
    MapWithMemoryTracking<UInt64, UInt64> sizes;
};

/// Lists all data of the lost table. Returns the inserts in the order in which they were written. `check_cancelled` is called by several threads.
VectorWithMemoryTracking<UncertainInsert> findUncertainInserts(
    const DataLocation & lost, const TableState & state, const std::function<void()> & check_cancelled);

/// Which object of the insert is which file. Returns nothing if the insert was not finished, and says so in the log. Then nobody has got an
/// answer to it. For an insert with one object, the archive of a packed part, only `blobs` is there. Also returns nothing if it was finished,
/// but something is missing or damaged. Only these are added to `damaged`.
std::optional<Manifest> readUncertainInsert(
    const DataLocation & lost, const UncertainInsert & insert, const LoggerPtr & log, std::atomic<size_t> & damaged);

/// The deduplication tokens of an insert that an earlier recovery has made a detached part of. `key_prefix` is the one of the disk.
VectorWithMemoryTracking<String> readInsertTokens(const IObjectStorage & storage, const String & key_prefix, const PartRecord & record);

struct CopiedInsert
{
    /// With the keys of the copies.
    Manifest manifest;
    /// The bytes of the manifest, if the insert has one.
    String manifest_text;
    UInt64 own_blobs = 0;
    UInt64 own_bytes = 0;
};

/// Copies all objects of the insert, because the lost table can have sent a request to delete them that is still on its way. `manifest` is
/// the one from `readUncertainInsert`.
CopiedInsert copyUncertainInsert(
    const DataLocation & lost, const UncertainInsert & insert, Manifest && manifest, const DataLocation & recovered, const String & uid);

/// Whether objects of the insert have disappeared since it was found. A server of the lost table can have sent the requests to delete a failed
/// insert before it stopped.
bool isBeingDeleted(const DataLocation & lost, const UncertainInsert & insert);

}
