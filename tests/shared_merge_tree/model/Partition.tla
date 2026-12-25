----------------------------- MODULE Partition ------------------------------
EXTENDS Naturals, FiniteSets

\* One partition. Inserts use one deduplication token. A block lock at 5 or
\* 7 belongs to a drop. Numbers 4, 6 and 8 are attempts to insert the token.
CONSTANT Fault
VARIABLES next, locks, plans, watermark, token, cleaning, parts, merging,
          detached, expected, droppedThrough, staleMerge

vars == <<next, locks, plans, watermark, token, cleaning, parts, merging,
          detached, expected, droppedThrough, staleMerge>>
Drops == {5, 7}
Attempts == {4, 6, 8}
Single(i) == [blocks |-> {i}, version |-> 0]
Original == Single(2)
Blocks(ps) == UNION {p.blocks : p \in ps}
Below(w) == {p \in parts : \A i \in p.blocks : i < w}

Init ==
    \E initial \in {{}, {1, 2, 3}} :
        /\ next = 4
        /\ locks = {}
        /\ plans = [w \in Drops |-> [seen |-> 0, inputs |-> {}, ready |-> FALSE]]
        /\ watermark = 0
        /\ token = 0
        /\ cleaning = 0
        /\ parts = {Single(i) : i \in initial}
        /\ merging = {}
        /\ detached = 0
        /\ expected = initial
        /\ droppedThrough = 0
        /\ staleMerge = FALSE

\* The scheduler can delay the first insert until a drop revokes its lock.
Allocate ==
    /\ next <= 8
    /\ next' = next + 1
    /\ locks' = locks \cup {next}
    /\ IF next \in Drops
       THEN plans' = [plans EXCEPT ![next] =
                [seen |-> watermark, inputs |-> Below(next), ready |-> Fault = "NoSync"]]
       ELSE UNCHANGED plans
    /\ UNCHANGED <<staleMerge, watermark, token, cleaning, parts, merging, detached, expected, droppedThrough>>

\* These are atomic Keeper decisions. A canceled insert can retry above
\* the cut. Only a token above the current watermark suppresses an insert.
Insert(i) ==
    /\ i \in locks \cap Attempts
    /\ locks' = locks \ {i}
    /\ IF token = 0 \/ token < watermark
       THEN /\ parts' = parts \cup {Single(i)}
            /\ token' = i
            /\ expected' = expected \cup {i}
       ELSE UNCHANGED <<parts, token, expected>>
    /\ UNCHANGED <<staleMerge, next, plans, watermark, cleaning, merging, detached, droppedThrough>>

Cancel(i, w) ==
    /\ w \in locks \cap Drops
    /\ i \in locks \cap Attempts
    /\ i < w
    /\ Fault # "NoCancel"
    /\ locks' = locks \ {i}
    /\ UNCHANGED <<staleMerge, next, plans, watermark, token, cleaning, parts, merging, detached, expected, droppedThrough>>

Drained(w) == Fault = "NoCancel" \/ (\A i \in locks \cap Attempts : i > w)

\* Refresh the snapshot after cancellation, including after a failed multi.
Plan(w) ==
    /\ w \in locks \cap Drops
    /\ Drained(w)
    /\ Fault # "NoSync"
    /\ plans' = [plans EXCEPT ![w].inputs = Below(w), ![w].ready = TRUE]
    /\ UNCHANGED <<staleMerge, next, locks, watermark, token, cleaning, parts, merging, detached, expected, droppedThrough>>

Drop(w) ==
    /\ w \in locks \cap Drops
    /\ Drained(w)
    /\ plans[w].ready
    /\ plans[w].inputs \subseteq parts
    \* Each successful drop changes the watermark. Its value identifies
    \* the version read at allocation within this bounded run.
    /\ watermark = plans[w].seen \/ Fault = "Regress"
    /\ locks' = locks \ {w}
    /\ parts' = parts \ plans[w].inputs
    /\ watermark' = w
    /\ droppedThrough' = IF w > droppedThrough THEN w ELSE droppedThrough
    /\ expected' = {i \in expected : i > w}
    /\ UNCHANGED <<staleMerge, next, plans, token, cleaning, merging, detached>>

StartClean ==
    /\ cleaning = 0 /\ token # 0 /\ token < watermark
    /\ cleaning' = token
    /\ UNCHANGED <<staleMerge, next, locks, plans, watermark, token, parts, merging, detached, expected, droppedThrough>>

FinishClean ==
    /\ cleaning # 0
    \* A block identifies the creation here. All these nodes have version 0.
    /\ token' = IF token = cleaning \/ Fault = "VersionOnly" THEN 0 ELSE token
    /\ cleaning' = 0
    /\ UNCHANGED <<staleMerge, next, locks, plans, watermark, parts, merging, detached, expected, droppedThrough>>

\* Change a middle input without changing its block range.
Mutate ==
    /\ Original \in parts
    /\ parts' = (parts \ {Original}) \cup {[Original EXCEPT !.version = 1]}
    /\ UNCHANGED <<staleMerge, next, locks, plans, watermark, token, cleaning, merging, detached, expected, droppedThrough>>

Detach ==
    /\ Original \in parts
    /\ parts' = parts \ {Original}
    /\ detached' = IF Fault = "ReuseUid" THEN 2 ELSE 9
    /\ expected' = expected \ {2}
    /\ UNCHANGED <<staleMerge, next, locks, plans, watermark, token, cleaning, merging, droppedThrough>>

\* Capture all inputs. There can be a change between selection and commit.
SelectMerge ==
    /\ merging = {}
    /\ Cardinality(parts) >= 2
    /\ \A i \in locks :
        (\A b \in Blocks(parts) : b < i) \/ (\A b \in Blocks(parts) : b > i)
    /\ merging' = parts
    /\ UNCHANGED <<staleMerge, next, locks, plans, watermark, token, cleaning, parts, detached, expected, droppedThrough>>

Endpoint(p) ==
    \/ \A b \in Blocks(merging) : \E i \in p.blocks : i <= b
    \/ \A b \in Blocks(merging) : \E i \in p.blocks : i >= b

Merge ==
    /\ merging # {}
    /\ \A p \in merging : (Fault = "Endpoints" /\ ~Endpoint(p)) \/ p \in parts
    /\ parts' = (parts \ merging) \cup {[blocks |-> Blocks(merging), version |-> 2]}
    /\ merging' = {}
    /\ staleMerge' = ~(merging \subseteq parts)
    /\ UNCHANGED <<next, locks, plans, watermark, token, cleaning, detached, expected, droppedThrough>>

Next ==
    \/ Allocate \/ StartClean \/ FinishClean \/ Mutate \/ Detach \/ SelectMerge \/ Merge
    \/ \E i \in locks \cap Attempts : Insert(i)
    \/ \E w \in locks \cap Drops :
        \/ Plan(w) \/ Drop(w)
        \/ \E i \in locks \cap Attempts : Cancel(i, w)

I6 == ~staleMerge
I19 == /\ watermark = droppedThrough
       /\ \A i \in Blocks(parts) : i > droppedThrough
I14 == {i \in expected : i \in Attempts} = IF token > watermark THEN {token} ELSE {}
I4 == detached # 2
I2 == Blocks(parts) = expected
I3 == \A p, q \in parts :
          p = q \/ (\A b \in p.blocks : \A c \in q.blocks : b < c)
                \/ (\A b \in p.blocks : \A c \in q.blocks : c < b)
=============================================================================
