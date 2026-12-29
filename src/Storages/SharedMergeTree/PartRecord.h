#pragma once

#include <Storages/SharedMergeTree/Records.h>


namespace DB::SharedMergeTree
{

struct Dependency
{
    String uid;
    String incarnation;
    UInt64 own_blobs = 0;
    UInt64 own_bytes = 0;
};

/// The log and `retired` need only this much of a removed part.
struct RemovedPart
{
    String uid;
    String name;
    UInt64 own_blobs = 0;
    UInt64 own_bytes = 0;
    VectorWithMemoryTracking<Dependency> deps;
};

struct Retired : RemovedPart
{
    Extensions extensions;
};

struct Blob
{
    String key;
    UInt64 size = 0;
    String path;
};

struct ManifestLocation
{
    String key;
    UInt64 size = 0;
};

struct File
{
    String path;
    String data;
};

/// A projection of a packed part has an archive of its own, the blob `<name>.proj/data.packed`.
struct PackedProjection
{
    String name;
    /// The end of the files in this archive that are read to open the projection.
    UInt64 metadata_end = 0;
    /// `sipHash128String` of the archive up to there.
    String metadata_hash;
};

struct Manifest
{
    String uid;
    VectorWithMemoryTracking<Blob> blobs;
    VectorWithMemoryTracking<File> files;
    Extensions extensions;
};

/// An insert that was uncertain when Keeper was lost: nobody knows whether it was acknowledged. A recovery has made a detached part from its
/// objects, see "Uncertain inserts" in `RECOVERY.md`.
struct Unconfirmed
{
    /// `duplicate` if the state of the lost table had all of its tokens. Then it usually is an unfinished attempt of an insert whose rows the
    /// table has. But the state remembers tokens longer than Keeper, so it can also be a later insert of the same data.
    /// Otherwise its epoch in that state, `open` or `closed`. In a closed one, the insert has usually failed.
    String status;
    /// When its newest object was written.
    Int64 written = 0;
    /// The metadata version with which the table was recovered, if the part has a newer one: it was written after an `ALTER` that was lost.
    std::optional<Int32> recovered_version = {};
};

struct PartRecord : RemovedPart
{
    UInt64 rows = 0;
    UInt64 bytes = 0;
    UInt64 uncompressed_bytes = 0;
    Int32 metadata_version = 0;
    /// The hashes of the TTLs of the table and of its columns by which the bounds in the part were calculated. Without one, nobody knows
    /// whether these bounds are from the present TTLs.
    std::optional<String> ttl_hash;
    std::optional<String> column_ttl_hash;
    std::optional<String> partition;
    VectorWithMemoryTracking<File> minmax;
    String checksum;
    Int64 created = 0;
    String storage;
    UInt64 metadata_end = 0;
    UInt64 index_end = 0;
    /// `sipHash128String` of the bytes that are read to open the part: `data.packed` up to `metadata_end`, or the whole manifest of
    /// a full part. Compare it before parsing them.
    String metadata_hash;
    VectorWithMemoryTracking<PackedProjection> projections;
    /// The content of `invalidated_system_columns.txt` of a packed part, which is not in the archive. A full part has it in the manifest.
    std::optional<String> invalidated_columns;
    VectorWithMemoryTracking<Blob> blobs;
    std::optional<ManifestLocation> manifest;
    /// Only in a detached part, until it is attached.
    std::optional<Unconfirmed> unconfirmed;
    Extensions extensions;

    /// Whether these are the bytes that `metadata_hash` covers.
    bool isMetadata(std::string_view data) const;

    /// Parsing a record with an external manifest only verifies the manifest location. So whoever writes a manifest calls this check
    /// for all owners and the location check below. After that the hash proves that the contents are still the same.
    void checkManifest(const Manifest & contents) const;

    /// For a record that gets a new manifest: removes the owners from `deps` that have no object in `contents`. For example, the
    /// only object of a part that was attached is its manifest.
    void removeUnusedOwners(const Manifest & contents);

    /// Validate the location of our own objects against the table identity.
    /// Referenced objects can be in another incarnation with a different shard count.
    void checkOwnKeys(std::string_view incarnation, UInt64 shards, const Manifest * contents = nullptr) const;
};

struct AddedPart
{
    PartRecord part;
    /// A copy of the bytes that `metadata_hash` covers. An entry with a damaged copy can be read, because the part can be opened
    /// without it, and otherwise one copy would stop the whole log. So compare size and hash before parsing it.
    std::optional<String> small_files;

    /// Throws `CORRUPTED_DATA` if the copy does not belong to the part. Nothing is written without this check.
    void checkSmallFiles() const;
};

template <> Manifest parseRecord<Manifest>(std::string_view text);
template <> String serializeRecord<Manifest>(const Manifest & record);

}
