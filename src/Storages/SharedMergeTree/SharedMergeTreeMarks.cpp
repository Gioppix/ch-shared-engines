#include <Storages/SharedMergeTree/SharedMergeTreeMarks.h>

#include <Core/UUID.h>
#include <Storages/SharedMergeTree/Records.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/SipHash.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <algorithm>


namespace DB
{

using namespace SharedMergeTree;

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

namespace
{

/// Returns the id that the object has from now on.
String writeMark(const SharedMergeTreeRecoveryObjects & objects, const AnnouncedMark & mark)
{
    return objects.writeOnce(getMarkName(mark.number), Mark{mark.id, {}}).id;
}

void checkMark(const SharedMergeTreeRecoveryObjects & objects, const AnnouncedMark & mark)
{
    if (const auto id = writeMark(objects, mark); id != mark.id)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Keeper has started with an older copy of its data: it has announced the mark {} with the id {}, but the object storage has it with "
            "the id {}", mark.number, mark.id, id);
}

}

SharedMergeTreeMarks::SharedMergeTreeMarks(String root_, const String & bucket, const String & prefix)
    : root(std::move(root_)), path(root + "/marks/" + sipHash128String(bucket + "\n" + prefix))
{
}

void SharedMergeTreeMarks::write(zkutil::ZooKeeper & keeper, const SharedMergeTreeRecoveryObjects & objects)
{
    AnnouncedMark next;
    next.number = 1;
    next.id = getHexUIntLowercase(UUIDHelpers::generateV4().toUnderType());

    Coordination::Requests ops;
    Coordination::Responses responses;
    String data;
    Coordination::Stat stat;
    if (keeper.tryGet(path, data, &stat))
    {
        const auto last = parseRecord<AnnouncedMark>(data);
        /// Whoever has announced it can have died before the object was written.
        if (last != written)
            checkMark(objects, last);
        next.number = last.number + 1;
        next.previous_id = last.id;
        ops.push_back(zkutil::makeSetRequest(path, serializeRecord(next), stat.version));
    }
    else
    {
        /// A root without its id is neither free nor usable. Nobody could create or recover a table in it.
        const auto check_root = zkutil::makeCheckRequest(root + "/id", -1);
        const auto parent = root + "/marks";
        const auto code
            = keeper.tryMulti({check_root, zkutil::makeCreateRequest(parent, "", zkutil::CreateMode::Persistent)}, responses);
        if (code == Coordination::Error::ZNONODE)
            return;
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
            throw Coordination::Exception::fromPath(code, parent);
        ops = {check_root, zkutil::makeCreateRequest(path, serializeRecord(next), zkutil::CreateMode::Persistent)};
    }

    const auto code = keeper.tryMulti(ops, responses);
    if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNODEEXISTS || code == Coordination::Error::ZNONODE)
        return;
    if (code != Coordination::Error::ZOK)
        throw Coordination::Exception::fromPath(code, path);

    checkMark(objects, next);
    written = next;
}

SharedMergeTreeMarks::Comparison SharedMergeTreeMarks::compare(zkutil::ZooKeeper & keeper, const SharedMergeTreeRecoveryObjects & objects) const
{
    std::optional<UInt64> newest;
    for (const auto & name : objects.list())
        newest = std::max(newest, tryParseMarkName(name));
    if (!newest)
        return {Age::Unknown, "The object storage has no mark yet, so nothing shows whether Keeper has started with an older copy of its data"};
    const auto mark = objects.tryRead<Mark>(getMarkName(*newest));
    if (!mark)
        return {Age::Unknown, fmt::format("The mark {} was deleted a moment ago, so there is a newer one", *newest)};

    /// Only after the marks are listed. Otherwise one that is announced meanwhile would look like one that Keeper has lost.
    keeper.sync(path);
    String data;
    if (!keeper.tryGet(path, data))
        return {Age::Older, fmt::format(
            "Keeper has started with an older copy of its data: the object storage has the mark {}, and Keeper has not announced any", *newest)};

    const auto last = parseRecord<AnnouncedMark>(data);
    if (last.number > *newest + 1)
        return {Age::Unknown, fmt::format("Keeper has announced the mark {}, but the newest one in the object storage was {}", last.number, *newest)};
    const auto & id = last.number == *newest ? last.id : last.previous_id;
    if (last.number >= *newest && id == mark->id)
        return {Age::Current, {}};
    return {Age::Older, fmt::format(
        "Keeper has started with an older copy of its data: the object storage has the mark {} with the id {}, and the last one that Keeper has "
        "announced is {} with the id {}", *newest, mark->id, last.number, last.id)};
}

}
