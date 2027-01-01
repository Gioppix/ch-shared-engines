--------------------------- MODULE ValidateLoad ---------------------------
EXTENDS Naturals, Sequences, TLC

\* One session compares Keeper with the deltas while other servers go on
\* writing. ValidateChain begins again after each new position, and its
\* writers stop. Here a new position does not invalidate what was read.
\* Keeper can be replaced by an older copy of itself. Entries committed
\* before are "a", and those that only the older copy gets are "b".
CONSTANTS Fault, MaxEntry, Writers,
          Old   \* With three entries, this one writes only before Keeper is replaced, and the other one only after it.
VARIABLES log, k, v, copy, era,   \* Keeper: the log, T/recovery with its version
          delta, base, fold,      \* the object storage, and a base on its way
          doomed,                 \* deltas whose deletion can still arrive
          writer,
          phase, r, how
keeper == <<log, k, v, copy, era>>
storage == <<delta, base, fold, doomed>>
reader == <<phase, r, how>>
vars == <<keeper, storage, writer, reader>>

NoDelta == [from |-> "-", ids |-> <<>>]
NoCopy == [log |-> <<>>, k |-> 0, v |-> 0, is |-> FALSE]
Idle == [stage |-> "idle", era |-> 0, k |-> 0, v |-> 0, own |-> NoDelta, found |-> NoDelta]
NoRead == [k |-> 0, v |-> 0, id |-> "a", first |-> 0, floor |-> 0, listed |-> {},
           chainId |-> "a", rest |-> <<>>, over |-> FALSE, missing |-> FALSE]
Id(p) == IF p = 0 THEN "a" ELSE log[p]
Last(d) == d.ids[Len(d.ids)]

Init ==
    /\ log = <<>> /\ k = 0 /\ v = 0 /\ copy = NoCopy /\ era = 0
    /\ delta = [f \in 0..(MaxEntry - 1) |-> NoDelta]
    /\ base = [p |-> 0, id |-> "a"] /\ fold = [p |-> 0, id |-> "a"] /\ doomed = {}
    /\ writer = [w \in Writers |-> Idle]
    /\ phase = "begin" /\ r = NoRead /\ how = "-"

\* ---- Keeper ----
Commit ==
    /\ Len(log) < MaxEntry /\ log' = Append(log, IF era = 0 THEN "a" ELSE "b")
    /\ UNCHANGED <<k, v, copy, era, storage, writer, reader>>

Copy ==
    /\ ~copy.is /\ era = 0 /\ copy' = [log |-> log, k |-> k, v |-> v, is |-> TRUE]
    /\ UNCHANGED <<log, k, v, era, storage, writer, reader>>

\* No session goes on with an older Keeper, so the comparison begins again.
Replace ==
    /\ copy.is /\ era = 0 /\ era' = 1
    /\ log' = copy.log /\ k' = copy.k /\ v' = copy.v
    /\ phase' = "begin" /\ r' = NoRead /\ how' = "-"
    /\ UNCHANGED <<copy, storage, writer>>

\* ---- Writers of deltas, as in writeDelta ----
Read(w) ==
    /\ writer[w].stage = "idle" /\ (Old \in Writers => (w = Old) = (era = 0))
    /\ \E m \in (k + 1)..Len(log) :
        writer' = [writer EXCEPT ![w] = [stage |-> "read", era |-> era, k |-> k, v |-> v,
            own |-> [from |-> Id(k), ids |-> SubSeq(log, k + 1, m)], found |-> NoDelta]]
    /\ UNCHANGED <<keeper, storage, reader>>

\* Also of a server whose session has ended. The name decides who was first.
Put(w) ==
    LET me == writer[w] IN
    /\ me.stage = "read"
    /\ delta' = IF delta[me.k] = NoDelta THEN [delta EXCEPT ![me.k] = me.own] ELSE delta
    /\ writer' = [writer EXCEPT ![w].stage = "put", ![w].found = delta'[me.k]]
    /\ UNCHANGED <<keeper, base, fold, doomed, reader>>

InLog(d, p) == /\ d.from = Id(p) /\ p + Len(d.ids) <= Len(log)
               /\ \A i \in 1..Len(d.ids) : log[p + i] = d.ids[i]

Advance(w) ==
    LET me == writer[w]
        mine == me.era = era /\ me.v = v
        right == InLog(me.found, me.k) \/ Fault = "NoCompare"
    IN
    /\ me.stage = "put"
    /\ writer' = [writer EXCEPT ![w] = IF mine /\ ~right THEN [me EXCEPT !.stage = "lost"] ELSE Idle]
    /\ IF mine /\ right /\ me.k + Len(me.found.ids) <= Len(log)
       THEN k' = me.k + Len(me.found.ids) /\ v' = v + 1
       ELSE UNCHANGED <<k, v>>
    /\ UNCHANGED <<log, copy, era, storage, reader>>

\* ---- Bases: at a position that Keeper has shown, written later ----
Fold ==
    /\ k > fold.p /\ fold' = [p |-> k, id |-> Id(k)]
    /\ UNCHANGED <<keeper, delta, base, doomed, writer, reader>>

WriteBase ==
    /\ fold.p > base.p /\ base' = fold
    /\ UNCHANGED <<keeper, delta, fold, doomed, writer, reader>>

\* Only what lies below a base that was there when Keeper was asked for the
\* last time. A base above an older position stops everybody. The request can
\* arrive much later.
Decide ==
    /\ era = 0 \/ Fault = "LateLimit"
    /\ doomed' = {f \in DOMAIN delta : f < base.p} /\ doomed' # doomed
    /\ UNCHANGED <<keeper, delta, base, fold, writer, reader>>

Trim ==
    /\ \E f \in doomed : delta[f] # NoDelta /\ delta' = [delta EXCEPT ![f] = NoDelta]
    /\ UNCHANGED <<keeper, base, fold, doomed, writer, reader>>

\* ---- The comparison ----
RECURSIVE Walk(_, _, _)
Walk(p, id, listed) ==
    IF p \in listed /\ delta[p] # NoDelta /\ delta[p].from = id
    THEN delta[p].ids \o Walk(p + Len(delta[p].ids), Last(delta[p]), listed)
    ELSE <<>>
RECURSIVE Ends(_, _)
Ends(p, listed) ==
    {p} \cup IF p \in listed /\ delta[p] # NoDelta THEN Ends(p + Len(delta[p].ids), listed) ELSE {}

Begin ==
    /\ phase = "begin" /\ phase' = "list"
    /\ r' = [NoRead EXCEPT !.k = k, !.v = v, !.id = Id(k), !.first = base.p]
    /\ UNCHANGED <<keeper, storage, writer, how>>

List ==
    /\ phase = "list"
    /\ r' = [r EXCEPT !.floor = base.p, !.over = base.p > r.k, !.missing = FALSE, !.rest = <<>>,
                      !.listed = {f \in DOMAIN delta : f >= base.p /\ delta[f] # NoDelta}]
    /\ phase' = IF base.p > r.k THEN "verify" ELSE "read"
    /\ UNCHANGED <<keeper, storage, writer, how>>

\* The end of the chain at the position of the first read.
ReadOwn ==
    /\ phase = "read" /\ phase' = "rest"
    /\ LET ids == Walk(r.floor, base.id, r.listed)
           there == r.k \in Ends(r.floor, r.listed) /\ r.k - r.floor <= Len(ids)
       IN r' = [r EXCEPT !.missing = ~there,
                         !.chainId = IF ~there THEN "-" ELSE IF r.k = r.floor THEN base.id ELSE ids[r.k - r.floor]]
    /\ UNCHANGED <<keeper, storage, writer, how>>

\* Only what was listed, so this ends under any load.
ReadRest ==
    /\ phase = "rest" /\ phase' = "relist"
    /\ LET rest == IF r.missing THEN <<>> ELSE Walk(r.k, r.chainId, r.listed)
       IN r' = [r EXCEPT !.rest = rest, !.missing = @ \/ r.k + Len(rest) \in r.listed]
    /\ UNCHANGED <<keeper, storage, writer, how>>

Relist ==
    /\ phase = "relist"
    /\ phase' = IF base.p # r.floor THEN "list" ELSE IF r.missing THEN "stopped" ELSE "verify"
    /\ UNCHANGED <<keeper, storage, writer, r, how>>

Verify ==
    LET end == r.k + Len(r.rest)
        ChainId(p) == IF p = r.k THEN r.chainId ELSE r.rest[p - r.k]
        same == v = r.v
        outdated == r.over \/ r.chainId # r.id
        Equal(from) == /\ ChainId(from) = Id(from) /\ end <= Len(log)
                       /\ \A p \in (from + 1)..end : log[p] = ChainId(p)
    IN
    /\ phase = "verify"
    /\ phase' =
        IF same THEN IF ~outdated /\ Equal(r.k) THEN "ready" ELSE "stopped"
        ELSE IF Fault = "BeginAgain" THEN "begin"
        ELSE IF outdated THEN IF Fault = "AccuseAtOnce" THEN "stopped" ELSE "begin"
        ELSE IF Fault = "TrustVersion" THEN "ready"
        ELSE IF k > end \/ Equal(k) THEN "ready" ELSE "stopped"
    /\ how' = IF same THEN "same" ELSE IF k > end THEN "passed" ELSE "inside"
    /\ UNCHANGED <<keeper, storage, writer, r>>

Next == phase \notin {"ready", "stopped"} /\ (   \* The comparison has ended.
    \/ Commit \/ Copy \/ Replace \/ Fold \/ WriteBase \/ Decide \/ Trim
    \/ \E w \in Writers : Read(w) \/ Put(w) \/ Advance(w)
    \/ Begin \/ List \/ ReadOwn \/ ReadRest \/ Relist \/ Verify)
Spec == Init /\ [][Next]_vars

Same == Permutations(Writers)

\* While Keeper has lost nothing, nobody stops.
Healthy == era = 0 => phase # "stopped" /\ \A w \in Writers : writer[w].stage # "lost"

\* Who goes on has seen no entry that this Keeper does not have.
Complete ==
    phase = "ready" =>
        LET end == r.k + Len(r.rest) IN
        /\ end <= Len(log) /\ r.chainId = Id(r.k)
        /\ \A p \in (r.k + 1)..end : log[p] = r.rest[p - r.k]

\* A comparison begins again only after a new base, and not after each delta.
Steady == [][(phase = "verify" /\ phase' = "begin" /\ era' = era /\ era = 0) => base.p > r.first]_vars

\* Each way through the comparison is really taken.
NoPassed == Fault # "PassedProbe" \/ ~(phase = "ready" /\ how = "passed")
NoInside == Fault # "InsideProbe" \/ ~(phase = "ready" /\ how = "inside" /\ r.rest # <<>>)
NoAlarm == Fault # "AlarmProbe" \/ ~(phase = "stopped" /\ how = "inside")
=============================================================================
