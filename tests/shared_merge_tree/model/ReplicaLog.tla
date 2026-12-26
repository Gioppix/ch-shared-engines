----------------------------- MODULE ReplicaLog -----------------------------
EXTENDS Naturals, Sequences

\* a is committed, b has an older block lock than the mutation. The
\* mutation increments both rows once. The follower can defer a merge.
CONSTANT Fault
VARIABLES parts, log, lock, mutation, cache, applied, deferred

vars == <<parts, log, lock, mutation, cache, applied, deferred>>
Initial == {"a"}
Original == {"a", "b", "ab"}
Updated(p) == CASE p = "a" -> "a+" [] p = "b" -> "b+" [] p = "ab" -> "ab+"

Init ==
    /\ parts = Initial /\ log = <<>>
    /\ lock = TRUE /\ mutation = "pending"
    /\ cache = Initial /\ applied = 0 /\ deferred = 0

\* Model one successful multi. Losing the response does not split it.
Change(kind, remove, add) ==
    /\ remove \subseteq parts
    /\ parts' = (parts \ remove) \cup add
    /\ log' = IF Fault = "MissingEntry" /\ kind = "mutate"
              THEN log ELSE Append(log, [kind |-> kind, remove |-> remove, add |-> add])
    /\ UNCHANGED <<cache, applied, deferred>>

CommitInsert ==
    /\ lock
    /\ Change("insert", {}, {"b"})
    /\ lock' = FALSE
    /\ UNCHANGED mutation

LoseLock ==
    /\ lock
    /\ lock' = FALSE
    /\ UNCHANGED <<parts, log, mutation, cache, applied, deferred>>

Mutate ==
    /\ mutation = "pending"
    /\ \E p \in parts \cap Original : Change("mutate", {p}, {Updated(p)})
    /\ UNCHANGED <<lock, mutation>>

FinishMutation ==
    /\ mutation = "pending" /\ parts \cap Original = {}
    /\ ~lock \/ Fault = "IgnoreLock"
    /\ mutation' = "done"
    /\ UNCHANGED <<parts, log, lock, cache, applied, deferred>>

Merge ==
    /\ Change("merge", {"a", "b"}, {"ab"}) \/ Change("merge", {"a+", "b+"}, {"ab+"})
    /\ UNCHANGED <<lock, mutation>>

Drop ==
    /\ ~lock /\ parts # {}
    /\ Change("drop", parts, {})
    /\ UNCHANGED <<lock, mutation>>

Apply(ps, e) == (ps \ e.remove) \cup e.add

\* If a later entry consumes the merge output, switch before applying it.
Replay ==
    /\ applied < Len(log)
    /\ LET e == log[applied + 1]
           consumes == deferred # 0 /\ log[deferred].add \cap e.remove # {}
       IN  \/ /\ e.kind = "merge" /\ deferred = 0
              /\ deferred' = applied + 1
              /\ cache' = IF Fault = "DoubleRead" THEN cache \cup e.add ELSE cache
           \/ /\ consumes /\ Fault # "SkipSwitch"
              /\ cache' = Apply(Apply(cache, log[deferred]), e)
              /\ deferred' = 0
           \/ /\ ~consumes \/ Fault = "SkipSwitch"
              /\ cache' = Apply(cache, e)
              /\ UNCHANGED deferred
    /\ applied' = applied + 1
    /\ UNCHANGED <<parts, log, lock, mutation>>

Switch ==
    /\ deferred # 0
    /\ cache' = Apply(cache, log[deferred])
    /\ deferred' = 0
    /\ UNCHANGED <<parts, log, lock, mutation, applied>>

\* Replay includes the record of an unopened part. The broken variant
\* advances the position without retaining the record after a failed GET.
SkipMissing ==
    /\ Fault = "SkipMissing" /\ applied < Len(log)
    /\ log[applied + 1].add # {}
    /\ applied' = applied + 1
    /\ UNCHANGED <<parts, log, lock, mutation, cache, deferred>>

Next ==
    \/ CommitInsert \/ LoseLock \/ Mutate \/ FinishMutation \/ Merge \/ Drop
    \/ Replay \/ Switch \/ SkipMissing

\* Independent reconstruction using single-use identities, regardless of
\* the order of local replacements. A delayed merge preserves row values.
Fold(n) ==
    (Initial \cup UNION {log[i].add : i \in 1..n}) \ UNION {log[i].remove : i \in 1..n}
Expand(ps) ==
    (ps \ {"ab", "ab+"})
    \cup (IF "ab" \in ps THEN {"a", "b"} ELSE {})
    \cup (IF "ab+" \in ps THEN {"a+", "b+"} ELSE {})

I11 == parts = Fold(Len(log))
I12 == /\ Expand(cache) = Expand(Fold(applied))
       /\ (deferred = 0 => cache = Fold(applied))
       /\ IF deferred # 0
          THEN /\ log[deferred].add \subseteq Fold(applied)
               /\ cache = (Fold(applied) \ log[deferred].add) \cup log[deferred].remove
          ELSE TRUE
I15 == mutation = "done" => (~lock /\ parts \cap Original = {})
=============================================================================
