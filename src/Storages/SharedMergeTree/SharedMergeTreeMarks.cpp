#include <Storages/SharedMergeTree/SharedMergeTreeMarks.h>

#include <Core/UUID.h>
#include <Storages/SharedMergeTree/Records.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/SipHash.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <base/sleep.h>

#include <algorithm>


namespace DB
{

using namespace SharedMergeTree;

namespace
{

constexpr auto name_prefix = "mark-";
/// Keeper knows the last two. The others only show how old a Keeper is that lacks them.
constexpr UInt64 marks_to_keep = 10;
/// The list begins so many numbers before the one that Keeper knows. Then one request is enough, also if old marks were never deleted.
constexpr UInt64 marks_to_list = 20;
/// A second Keeper with a copy of the data can write marks at any time.
constexpr UInt64 max_age_of_answer_ms = 5 * 60 * 1000;
/// The next mark can change it. But many tables ask at the same time.
constexpr UInt64 max_age_of_unknown_ms = 5 * 1000;
constexpr UInt64 max_wait_ms = 10 * 1000;
constexpr UInt64 pause_ms = 100;

constexpr auto older_copy = "Keeper has started with an older copy of its data";

std::optional<AnnouncedMark> tryReadAnnounced(zkutil::ZooKeeper & keeper, const String & path, Coordination::Stat * stat = nullptr)
{
    String data;
    if (!keeper.tryGet(path, data, stat))
        return {};
    return parseRecord<AnnouncedMark>(data);
}

/// Returns the evidence if the object is there with another id.
std::optional<String> writeMark(const SharedMergeTreeRecoveryObjects & objects, const AnnouncedMark & mark)
{
    const auto id = objects.writeOnce(getMarkName(mark.number), Mark{mark.id, {}}).id;
    if (id == mark.id)
        return {};
    return fmt::format("{}: it has announced the mark {} with the id {}, but the object storage has it with the id {}",
        older_copy, mark.number, mark.id, id);
}

}

SharedMergeTreeMarks::SharedMergeTreeMarks(String root_, const String & bucket, const String & prefix)
    : root(std::move(root_)), path(root + "/marks/" + sipHash128String(bucket + "\n" + prefix))
{
}

void SharedMergeTreeMarks::syncNewSession(const KeeperPtr & keeper)
{
    {
        std::lock_guard lock(mutex);
        if (session.keeper.lock() == keeper)
            return;
    }
    keeper->sync(path);
}

UInt64 SharedMergeTreeMarks::rememberFirstNumber(const KeeperPtr & keeper, UInt64 number)
{
    std::lock_guard lock(mutex);
    if (session.keeper.lock() != keeper)
        session = {.keeper = keeper, .first_number = number};
    return session.first_number;
}

SharedMergeTreeMarks::Comparison SharedMergeTreeMarks::remember(const KeeperPtr & keeper, Comparison comparison)
{
    std::lock_guard lock(mutex);
    if (session.keeper.lock() == keeper)
    {
        session.last = comparison;
        session.watch.restart();
    }
    return comparison;
}

std::optional<String> SharedMergeTreeMarks::findObstacle(const Comparison & comparison, bool has_recovery)
{
    switch (comparison.age)
    {
        case Age::Current:
            return {};
        case Age::NoMarks:
            if (!has_recovery)
                return {};
            break;
        case Age::Older:
            return comparison.reason + ". Nothing is deleted there any more until Keeper has all its data again, or until the tables are "
                "recovered under an empty Keeper";
        case Age::Unknown:
            break;
    }
    return "Nothing is deleted before it is proven that Keeper has not started with an older copy of its data. " + comparison.reason;
}

bool SharedMergeTreeMarks::areAnnounced(zkutil::ZooKeeper & keeper) const
{
    return keeper.exists(path);
}

std::optional<String> SharedMergeTreeMarks::write(const KeeperPtr & keeper, const SharedMergeTreeRecoveryObjects & objects)
{
    AnnouncedMark next;
    next.number = 1;
    next.id = getHexUIntLowercase(UUIDHelpers::generateV4().toUnderType());

    Coordination::Requests ops;
    Coordination::Responses responses;
    Coordination::Stat stat;
    syncNewSession(keeper);
    const auto last = tryReadAnnounced(*keeper, path, &stat);
    /// Before the own mark is announced. Otherwise it would not count as one of this session.
    rememberFirstNumber(keeper, last ? last->number : 0);
    if (last)
    {
        const bool is_seen = [&]
        {
            std::lock_guard lock(mutex);
            return seen == last;
        }();
        /// Whoever has announced it can have died before the object was written.
        if (!is_seen)
            if (auto evidence = writeMark(objects, *last))
                return evidence;
        next.number = last->number + 1;
        next.previous_id = last->id;
        ops.push_back(zkutil::makeSetRequest(path, serializeRecord(next), stat.version));
    }
    else
    {
        /// A root without its id is neither free nor usable. Nobody could create or recover a table in it.
        const auto check_root = zkutil::makeCheckRequest(root + "/id", -1);
        const auto parent = root + "/marks";
        const auto code
            = keeper->tryMulti({check_root, zkutil::makeCreateRequest(parent, "", zkutil::CreateMode::Persistent)}, responses);
        if (code == Coordination::Error::ZNONODE)
            return {};
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
            throw Coordination::Exception::fromPath(code, parent);
        ops = {check_root, zkutil::makeCreateRequest(path, serializeRecord(next), zkutil::CreateMode::Persistent)};
    }

    const auto code = keeper->tryMulti(ops, responses);
    if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNODEEXISTS || code == Coordination::Error::ZNONODE)
        return {};
    if (code != Coordination::Error::ZOK)
        throw Coordination::Exception::fromPath(code, path);

    if (auto evidence = writeMark(objects, next))
        return evidence;
    std::lock_guard lock(mutex);
    seen = next;
    return {};
}

SharedMergeTreeMarks::Comparison SharedMergeTreeMarks::compare(const KeeperPtr & keeper, const SharedMergeTreeRecoveryObjects & objects)
{
    syncNewSession(keeper);
    const auto before = tryReadAnnounced(*keeper, path);
    const UInt64 first_number = rememberFirstNumber(keeper, before ? before->number : 0);

    std::optional<String> start_after;
    if (before && before->number > marks_to_list)
        start_after = getMarkName(before->number - marks_to_list);
    std::optional<UInt64> newest;
    std::optional<time_t> time;
    for (const auto & [name, last_modified] : objects.listWithTimes(name_prefix, start_after))
    {
        const auto number = tryParseMarkName(name);
        if (!number || (newest && *newest >= *number))
            continue;
        newest = number;
        time = last_modified ? std::make_optional(last_modified) : std::nullopt;
    }

    auto answer = [&](Age age, String reason) { return remember(keeper, {.age = age, .reason = std::move(reason), .time = {}}); };

    /// Only after the marks are listed. Otherwise one that is announced meanwhile would look like one that Keeper has lost.
    keeper->sync(path);
    const auto last = tryReadAnnounced(*keeper, path);
    if (!newest)
    {
        if (!before && !last)
            return answer(Age::NoMarks, "The object storage has no mark that could show whether Keeper has started with an older copy of its data");
        return answer(Age::Unknown, "Keeper has announced a mark, but the object storage does not have it yet");
    }
    if (!last)
        return answer(Age::Older, fmt::format("{}: the object storage has the mark {}, and Keeper has not announced any", older_copy, *newest));
    if (*newest > last->number)
        return answer(Age::Older, fmt::format("{}: the object storage has the mark {}, and the last one that Keeper has announced is {}",
            older_copy, *newest, last->number));
    if (*newest + 1 < last->number)
        return answer(Age::Unknown, fmt::format("Keeper has announced the mark {}, but the newest one in the object storage was {}", last->number, *newest));

    const auto mark = objects.tryRead<Mark>(getMarkName(*newest), /*is_expected=*/ true);
    if (!mark)
        return answer(Age::Unknown, fmt::format("The mark {} was deleted a moment ago, so there is a newer one", *newest));
    const auto & id = last->number == *newest ? last->id : last->previous_id;
    if (id != mark->id)
        return answer(Age::Older, fmt::format("{}: the object storage has the mark {} with the id {}, and Keeper has announced it with the id {}",
            older_copy, *newest, mark->id, id.value_or("")));
    if (last->number == *newest)
    {
        std::lock_guard lock(mutex);
        seen = last;
    }
    if (*newest <= first_number)
        return answer(Age::Unknown, fmt::format(
            "The newest mark in the object storage is {}, and Keeper has not announced a later one since the current session with it has begun", *newest));
    return remember(keeper, {.age = Age::Current, .reason = {}, .time = time});
}

SharedMergeTreeMarks::Comparison SharedMergeTreeMarks::compareSometimes(const KeeperPtr & keeper, const SharedMergeTreeRecoveryObjects & objects)
{
    {
        std::lock_guard lock(mutex);
        if (session.last && session.keeper.lock() == keeper
            && session.watch.elapsedMilliseconds() < (session.last->age == Age::Unknown ? max_age_of_unknown_ms : max_age_of_answer_ms))
            return *session.last;
    }
    return compare(keeper, objects);
}

SharedMergeTreeMarks::Comparison SharedMergeTreeMarks::compareAtOnce(
    const KeeperPtr & keeper, const SharedMergeTreeRecoveryObjects & objects, bool has_to_begin, const std::function<void()> & check_cancelled)
{
    auto is_answer = [&](const Comparison & comparison)
    {
        return comparison.age != Age::Unknown && (comparison.age != Age::NoMarks || !has_to_begin);
    };
    auto comparison = compareSometimes(keeper, objects);
    const Stopwatch watch;
    /// If another server is faster, its object can take a moment. If it dies before that, the next round writes the object.
    while (!is_answer(comparison))
    {
        check_cancelled();
        write(keeper, objects);
        comparison = compare(keeper, objects);
        if (is_answer(comparison))
            break;
        if (watch.elapsedMilliseconds() >= max_wait_ms)
            return {.age = Age::Unknown, .reason = std::move(comparison.reason), .time = {}};
        sleepForMilliseconds(pause_ms);
    }
    return comparison;
}

void SharedMergeTreeMarks::removeOld(const SharedMergeTreeRecoveryObjects & objects) const
{
    UInt64 newest = 0;
    VectorWithMemoryTracking<UInt64> numbers;
    for (const auto & object : objects.listWithTimes(name_prefix, /*start_after=*/ {}))
    {
        if (const auto number = tryParseMarkName(object.name))
        {
            numbers.push_back(*number);
            newest = std::max(newest, *number);
        }
    }
    VectorWithMemoryTracking<String> names;
    for (const UInt64 number : numbers)
        if (number + marks_to_keep <= newest)
            names.push_back(getMarkName(number));
    if (!names.empty())
        objects.remove(names);
}

}
