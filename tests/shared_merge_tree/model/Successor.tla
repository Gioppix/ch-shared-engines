----------------------------- MODULE Successor -----------------------------
EXTENDS Naturals, FiniteSets

\* A (1) is being restored as B (2) by two workers with different
\* candidate bases. A second loss starts C (3) in another Keeper.
\* The earlier Keeper can return and both its workers can still act.
\* Zero denotes no decision. An end naming its own root means dropped.
CONSTANT Fault
Sources == {1, 2}
Attempts == {2, 3}
Workers == {1, 2, 3}
Target(w) == IF w = 3 THEN 3 ELSE 2

VARIABLES replaced, oldWrite, pc, source, generation, start, tree, ending, published,
          copies, readBase, commands, decisions

vars == <<replaced, oldWrite, pc, source, generation, start, tree, ending, published,
          copies, readBase, commands, decisions>>
From(w) == IF w = 3 THEN source ELSE 1

Init ==
    /\ replaced = FALSE /\ oldWrite = "sent"
    /\ pc = [w \in Workers |-> IF w = 3 THEN "idle" ELSE "fence"]
    /\ source = 0
    /\ generation = [a \in Sources |-> "open"]
    /\ start = [b \in Attempts |-> 0] /\ tree = start /\ published = start
    /\ ending = [a \in Sources |-> 0]
    /\ copies = {} /\ readBase = 0
    /\ commands = [c \in {"off", "drop"} |-> "send"]
    /\ decisions = {}

\* Even an explicit request to recover B must establish that A chose B.
Loss ==
    /\ source = 0
    /\ source' \in (IF ending[1] = 2 THEN {2}
                    ELSE IF Fault = "LostSource" /\ start[2] # 0 /\ ending[1] = 1 THEN {2}
                    ELSE IF ending[1] = 0 THEN {1} ELSE {})
    /\ pc' = [pc EXCEPT ![3] = "fence"]
    /\ UNCHANGED <<replaced, oldWrite, generation, start, tree, ending, published, copies, readBase, commands, decisions>>

\* Each conditional write can lose its response. The extra step
\* reads the permanent decision, even if a different worker won.
Sent(w, next, retry) ==
    \E phase \in {next, retry} : pc' = [pc EXCEPT ![w] = phase]

Retry(w, retry, next) ==
    /\ pc[w] = retry
    /\ LET lost == (Fault = "NoRetry" /\ retry = "read generation")
                   \/ (Fault = "MissEnd" /\ retry = "read end")
       IN pc' = [pc EXCEPT ![w] = IF lost THEN "stop" ELSE next]
    /\ UNCHANGED <<replaced, oldWrite, source, generation, start, tree, ending, published, copies, readBase, commands, decisions>>

Fence(w) ==
    LET a == From(w) IN
    /\ pc[w] = "fence"
    /\ generation' = [generation EXCEPT ![a] = IF @ = "open" THEN "closed" ELSE @]
    /\ Sent(w, "check", "read generation")
    /\ UNCHANGED <<replaced, oldWrite, source, start, tree, ending, published, copies, readBase, commands, decisions>>

Check(w) ==
    LET a == From(w)
        ours == ending[a] = Target(w) /\ Fault # "StopOnDecision"
    IN
    /\ pc[w] = "check"
    /\ pc' = [pc EXCEPT ![w] =
        IF (generation[a] = "closed" \/ Fault = "IgnoreDisabled") /\ (ending[a] = 0 \/ ours)
        THEN "start" ELSE "stop"]
    /\ UNCHANGED <<replaced, oldWrite, source, generation, start, tree, ending, published, copies, readBase, commands, decisions>>

\* An issued request can arrive even after publication and trimming.
\* Replacing the permanent pointer by a trimmable base permits exactly
\* such a delayed write to recreate the decision with another value.
Fix(w) ==
    LET b == Target(w) IN
    /\ pc[w] = "start"
    /\ copies' = copies \cup {w}
    /\ IF w = 3 /\ source = 2
       THEN readBase' \in IF Fault = "ByPosition" THEN copies \cap {1, 2} ELSE {start[2]}
       ELSE UNCHANGED readBase
    /\ start' = [start EXCEPT ![b] =
        IF @ = 0 \/ (Fault = "TrimStart" /\ published[b] # 0) THEN w ELSE @]
    /\ Sent(w, "build", "read start")
    /\ UNCHANGED <<replaced, oldWrite, source, generation, tree, ending, published, commands, decisions>>

Build(w) ==
    LET b == Target(w) IN
    /\ pc[w] = "build" /\ published[b] = 0
    /\ tree' = [tree EXCEPT ![b] = IF Fault = "OwnBase" THEN w ELSE start[b]]
    /\ pc' = [pc EXCEPT ![w] = "end"]
    /\ UNCHANGED <<replaced, oldWrite, source, generation, start, ending, published, copies, readBase, commands, decisions>>

Decide(w) ==
    LET a == From(w)
        b == Target(w)
    IN
    /\ pc[w] = "end"
    /\ ending' = [ending EXCEPT ![a] = IF @ = 0 \/ Fault = "Overwrite" THEN b ELSE @]
    /\ decisions' = decisions \cup {<<a, ending'[a]>>}
    /\ Sent(w, "publish", "read end")
    /\ UNCHANGED <<replaced, oldWrite, source, generation, start, tree, published, copies, readBase, commands>>

Publish(w) ==
    LET b == Target(w) IN
    /\ pc[w] = "publish"
    /\ published' = [published EXCEPT ![b] =
        IF ending[From(w)] = b \/ Fault = "IgnoreWinner" THEN tree[b] ELSE @]
    /\ pc' = [pc EXCEPT ![w] = "stop"]
    /\ UNCHANGED <<replaced, oldWrite, source, generation, start, tree, ending, copies, readBase, commands, decisions>>

\* The old side can disable recovery and drop the table. Readback of
\* either write is independent of whether a recovery already won.
Result(c, g, e) ==
    IF (IF c = "drop" THEN e[1] = 1 ELSE g[1] = "disabled") THEN "won" ELSE "lost"

Old(c) ==
    /\ commands[c] = "send"
    /\ generation' = [generation EXCEPT ![1] =
        IF c = "off" /\ @ = "open" THEN "disabled" ELSE @]
    /\ ending' = [ending EXCEPT ![1] = IF c = "drop" /\ @ = 0 THEN 1 ELSE @]
    /\ decisions' = IF c = "drop" THEN decisions \cup {<<1, ending'[1]>>} ELSE decisions
    /\ \E reply \in {Result(c, generation', ending'), "retry"} : commands' = [commands EXCEPT ![c] = reply]
    /\ UNCHANGED <<replaced, oldWrite, pc, source, start, tree, published, copies, readBase>>

ReadOld(c) ==
    /\ commands[c] = "retry"
    /\ commands' = [commands EXCEPT ![c] =
        IF Fault = "AssumeSuccess" THEN "won" ELSE Result(c, generation, ending)]
    /\ UNCHANGED <<replaced, oldWrite, pc, source, generation, start, tree, ending, published, copies, readBase, decisions>>

\* The first worker for B can die between deciding and publishing.
\* The second must finish even if its first check already sees B.
StopWorker ==
    /\ pc[1] \in {"read end", "publish"}
    /\ pc' = [pc EXCEPT ![1] = "stop"]
    /\ UNCHANGED <<replaced, oldWrite, source, generation, start, tree, ending, published, copies, readBase, commands, decisions>>

Worker(w) ==
    \/ Fence(w) \/ Check(w) \/ Fix(w) \/ Build(w) \/ Decide(w) \/ Publish(w)
    \/ Retry(w, "read generation", "check")
    \/ Retry(w, "read start", "build")
    \/ Retry(w, "read end", "publish")

\* One old writer has an insert in flight when another observes the
\* closed generation. Its Keeper multi tests the persistent marker.
\* The old drop command above remains legal with that marker present.
Report ==
    /\ generation[1] = "closed" /\ ending[1] # 1 /\ ~replaced
    /\ replaced' = TRUE
    /\ UNCHANGED <<oldWrite, pc, source, generation, start, tree, ending, published,
                   copies, readBase, commands, decisions>>

Commit ==
    /\ oldWrite = "sent" /\ ending[1] # 1
    /\ ~replaced \/ Fault = "SkipMarker"
    /\ oldWrite' = IF replaced THEN "after" ELSE "before"
    /\ UNCHANGED <<replaced, pc, source, generation, start, tree, ending, published,
                   copies, readBase, commands, decisions>>

Work == \E w \in Workers : Worker(w)
Next == StopWorker \/ Loss \/ Report \/ Commit \/ Work \/ (\E c \in DOMAIN commands : Old(c) \/ ReadOld(c))
Spec == Init /\ [][Next]_vars /\ WF_vars(Work)

\* Compute rights for A's key independently at every root. A closed
\* generation with no end deliberately leaves a gap in authority.
MayDelete ==
    {r \in Workers :
        CASE r = 1 -> ending[1] = 1 \/ (ending[1] = 0 /\ (generation[1] # "closed" \/ Fault = "EarlyDelete"))
          [] r = 2 -> ending[1] = 2 /\
                       ((Fault = "FirstHop" /\ ending[2] # 0) \/ (ending[2] = 0 /\ generation[2] # "closed"))
          [] r = 3 -> ending[1] = 3 \/ ending[2] = 3}
Last == IF ending[1] = 3 \/ ending[2] = 3 THEN 3 ELSE IF ending[1] = 2 THEN 2 ELSE 1

I24 ==
    /\ commands["drop"] = "won" => ending[1] = 1
    /\ commands["off"] = "won" => generation[1] = "disabled"
    /\ \A pair \in decisions : ending[pair[1]] = pair[2]
    /\ \A a \in Sources : ending[a] \in {0, a} \/ generation[a] = "closed"
    /\ source = 2 => ending[1] = 2
    /\ published[2] # 0 => ending[1] = 2
    /\ published[3] # 0 => ending[source] = 3

I31 == MayDelete \subseteq {Last} /\ Cardinality(MayDelete) <= 1
Frozen == \A a \in Sources : (generation[a] = "closed" /\ ending[a] = 0) => a \notin MayDelete
I32 == \A b \in Attempts : published[b] # 0 => published[b] = start[b]
I34 == oldWrite # "after"
SelectedBase == readBase = 0 \/ readBase = start[2]
EventuallyOwned == <>[](MayDelete # {})
EventuallyPublished ==
    \A a \in Sources : \A b \in Attempts : (ending[a] = b /\ b # a) ~> (published[b] # 0)
=============================================================================
