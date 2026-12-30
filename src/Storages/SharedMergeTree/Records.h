#pragma once

#include <Common/StringUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Databases/ReplicatedDatabaseEntry.h>
#include <base/types.h>

#include <algorithm>
#include <array>
#include <optional>
#include <string_view>


namespace DB
{
class Exception;
}

namespace DB::SharedMergeTree
{

/// The counters for inserts, updates, merges and clones advance independently, in this order.
using Resolved = std::array<UInt64, 4>;

/// Keep the entire optional line, including any field separators and escapes we do not understand.
using Extensions = VectorWithMemoryTracking<String>;

void checkKeeperPath(std::string_view path);

inline bool isValidPartitionID(std::string_view id)
{
    return !id.empty() && std::ranges::all_of(id, [](char c) { return isAlphaNumericASCII(c) || c == '-'; });
}

struct AttemptID
{
    String epoch;
    char kind = 0;
    UInt64 counter = 0;

    static AttemptID parse(std::string_view text);
    String toString() const;
    bool isFence() const
    {
        return kind == 'f';
    }

    /// The key is relative to the disk prefix.
    String blobKey(std::string_view incarnation, UInt64 shards, UInt64 number) const;
    /// The owner of an object. Nothing if `blobKey` never returns such a key, for example for an object of another table.
    static std::optional<AttemptID> tryParseBlobKey(std::string_view key, std::string_view incarnation, UInt64 shards);
};

struct RootID
{
    String root_id;
    Extensions extensions;
};

struct TableMarker
{
    String incarnation;
    String root;
    String root_id;
    UInt64 shards = 0;
    /// Only if the table was created in a `Replicated` database: the definition contains all entries of its log up to this one. It is the entry
    /// of the `CREATE`, or the last one before a new replica has read all definitions. A replica that comes to older entries later must not
    /// execute them in this table. An older server accepts the key, but does not look at it.
    std::optional<ReplicatedDatabaseEntry> database_entry;
    Extensions extensions;
};

struct RegistryEntry
{
    String table_path;
    String incarnation;
    String root_id;
    String object_storage;
    String endpoint;
    String bucket;
    String prefix;
    UInt64 shards = 0;
    Extensions extensions;
    /// These two are only in `dropped_tables`. An older version does not know them, takes the record for damage and leaves the table alone.
    /// The table was not dropped here: another one has replaced it, or it was never published. The `root id` is the one that it had.
    std::optional<UInt64> foreign{};
    /// The table can still come back until `after-drop` says that it is deleted, see `RECOVERY.md`.
    std::optional<UInt64> returnable{};
};

struct TableObject
{
    String incarnation;
    String table_path;
    String root;
    String root_id;
    UInt64 shards = 0;
    Int64 created = 0;
    Extensions extensions;
};

struct Format
{
    /// The table writes its state to the object storage, so that it can be recovered without Keeper, see `RECOVERY.md`.
    /// The formats of a recovered table are not complete, and a server of this version would take the later ones for damage. So the name says
    /// `draft`, and `recovery` stays free: the last change to these formats takes it, and every server from before refuses such a table.
    static constexpr std::string_view recovery = "recovery draft";
    /// The table can have patch parts. The first lightweight `UPDATE` adds this, see `SharedMergeTreeKeeper::enableLightweightUpdates`.
    static constexpr std::string_view lightweight_updates = "lightweight updates";

    /// All features that this version knows. Every epoch names them: a feature can be added to a table that exists only if all its open epochs
    /// have it. An epoch without a feature, for example of an older version, does not support it.
    static constexpr std::array<std::string_view, 2> known_features{recovery, lightweight_updates};

    UInt64 layout_version = 1;
    /// A server that does not know one of them must not use the table.
    VectorWithMemoryTracking<String> features;
    Extensions extensions;

    bool has(std::string_view feature) const { return std::ranges::contains(features, feature); }
};

/// Of `T/format`, or of a state in the object storage. Throws `UNKNOWN_FORMAT_VERSION` if this version does not know one of them.
void checkKnownFeatures(const VectorWithMemoryTracking<String> & features);

struct Recovery
{
    UInt64 generation = 0;
    /// `off`, `starting` or `on`. While it is `starting`, nobody joins the table.
    String state = "off";
    /// The object storage has the state of the table after this entry of the log.
    Int64 position = 0;
    /// Of the entry at `position`. Only if the table has the feature.
    std::optional<String> id;
    Extensions extensions;
};

/// `T/recovering-<incarnation>`, or `T/abandoning-<incarnation>` after the attempt was given up: the path is reserved for a table that is being
/// recovered from the object storage.
struct Recovering
{
    /// The table that is lost.
    String source;
    /// The new table.
    String incarnation;
    String root;
    String root_id;
    /// The same as in the lost table.
    UInt64 shards = 0;
    Extensions extensions;
};

/// `T/replaced`: somebody has recovered this generation of the table in another Keeper.
struct Replaced
{
    UInt64 generation = 0;
    Extensions extensions;
};

struct Epoch
{
    String replica;
    String server;
    String host;
    UInt64 supported_layout = 1;
    VectorWithMemoryTracking<String> supported_features;
    Int64 created = 0;
    UInt64 session_timeout_ms = 0;
    std::optional<String> data_directory;
    Extensions extensions;
};

/// A replica of a `Replicated` database. Its server has the tables of the database.
struct DatabaseReplica
{
    /// Of the database in Keeper. Its name can change.
    String path;
    String shard;
    String replica;

    bool operator==(const DatabaseReplica &) const = default;
};

struct Replica
{
    String epoch;
    String server;
    String table_uuid;
    /// Nothing if the table is in another database.
    std::optional<DatabaseReplica> database_replica;
    Extensions extensions;
};

struct Active
{
    String server;
    Extensions extensions;
};

/// The lease on cleaning.
struct Cleaner
{
    String epoch;
    Extensions extensions;
};

struct ClosedEpochs
{
    VectorWithMemoryTracking<String> epochs;
    Extensions extensions;
};

struct ClosedEpoch
{
    Int64 created = 0;
    Extensions extensions;
};

struct Position
{
    UInt64 writes = 0;
    Int64 applied = -1;
    VectorWithMemoryTracking<Int64> in_use;
    Resolved resolved{};
    Extensions extensions;
};

struct Token
{
    String name;
    String uid;
    Int64 block = 0;
    Extensions extensions;
};

struct BlockRange
{
    Int64 first = 0;
    Int64 last = 0;
};

struct BlockNumbers
{
    Int64 base = 0;
    VectorWithMemoryTracking<BlockRange> void_ranges;
    Extensions extensions;
};

struct Mutations
{
    UInt64 next = 0;
    /// The metadata version of the last `ALTER` that had a mutation. Missing before the first one, never removed or lowered after it.
    std::optional<Int32> altered{};
    Extensions extensions;
};

struct Reference
{
    String incarnation;
    String table_path;
    UInt64 own_blobs = 0;
    UInt64 own_bytes = 0;
    Extensions extensions;
};

struct Cleaning
{
    VectorWithMemoryTracking<String> uids;
    Extensions extensions;
};

/// The file `insert_tokens.txt` in an inserted part of a table with the recovery feature. If Keeper is lost before the state of the table
/// contains the insert, nothing else tells its deduplication tokens.
struct InsertTokens
{
    static constexpr auto file_name = "insert_tokens.txt";

    /// Empty if the insert was not deduplicated.
    VectorWithMemoryTracking<String> tokens;
    Extensions extensions;
};

/// The last round of cleaning. Only for people and metrics: no decision depends on it.
struct LastCleaning
{
    static constexpr size_t max_error_size = 1000;

    /// The end of the last round without an error. Nothing if there was none yet.
    std::optional<Int64> finished;
    String replica;
    std::optional<String> error;
    /// When the last sweep that has ended began, by the clock of Keeper in seconds, and why it has deleted nothing. Both are kept
    /// until the next one ends. No deletion depends on them, only when the next sweep begins.
    std::optional<Int64> swept;
    std::optional<String> sweep_error;
    Extensions extensions;
};

/// The record type is determined by the Keeper path or object key. Both directions
/// enforce the same constraints, including on records supplied by a local writer.
template <typename T> T parseRecord(std::string_view text);
template <typename T> String serializeRecord(const T & record);

/// Whether `parseRecord` throws such an exception for content that it does not accept.
bool isDamagedRecord(const Exception & e);

}
