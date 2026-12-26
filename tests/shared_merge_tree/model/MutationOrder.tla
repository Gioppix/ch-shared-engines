--------------------------- MODULE MutationOrder ----------------------------
EXTENDS Naturals, FiniteSets

\* Two writers, one partition. Losing a version check requires a fresh
\* allocation. With only two writers there is at most one retry.
CONSTANT Fault
Writers == {"a", "b"}
VARIABLES next, number, version, logged, applied, done
Part == <<applied, done>>

Init ==
    /\ next = 11 /\ number = [w \in Writers |-> 0]
    /\ version = [w \in Writers |-> 0]
    /\ logged = {} /\ applied = 10 /\ done = {}

\* Use one-based versions to distinguish a read from an unset value.
Current == Cardinality(logged) + 1

Read(w) ==
    /\ version[w] = 0
    /\ (number[w] = 0) \/ Fault \in {"LateVersion", "KeepNumber"}
    /\ version' = [version EXCEPT ![w] = Current]
    /\ UNCHANGED <<next, number, logged, Part>>

Allocate(w) ==
    /\ number[w] = 0
    /\ version[w] # 0 \/ Fault = "LateVersion"
    /\ number' = [number EXCEPT ![w] = next] /\ next' = next + 1
    /\ UNCHANGED <<version, logged, Part>>

Commit(w) ==
    /\ version[w] # 0 /\ number[w] # 0 /\ number[w] \notin logged
    /\ IF version[w] = Current \/ Fault = "SkipCheck"
       THEN /\ logged' = logged \cup {number[w]}
            /\ UNCHANGED <<version, number>>
       ELSE /\ version' = [version EXCEPT ![w] = 0]
            /\ number' = IF Fault = "KeepNumber" THEN number ELSE [number EXCEPT ![w] = 0]
            /\ UNCHANGED logged
    /\ UNCHANGED <<next, Part>>

Apply(n) ==
    /\ n > applied
    /\ done' = done \cup {m \in logged : applied < m /\ m <= n}
    /\ applied' = n
    /\ UNCHANGED <<next, number, version, logged>>

Next ==
    \/ \E w \in Writers : Read(w) \/ Allocate(w) \/ Commit(w)
    \/ \E n \in logged : Apply(n)

NoSkip == \A n \in logged : n <= applied => n \in done
NoRetryWitness == Fault # "RetryProbe" \/ done # {12,13}
=============================================================================
