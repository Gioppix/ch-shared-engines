----------------------------- MODULE GuardIdentity -------------------------
EXTENDS Naturals

\* A position write, a table operation and a batch of DROP have read
\* the creation ids of their guards. None has changed its target yet,
\* so the expected data version of the target is zero.
CONSTANT Fault
Guards == {"epoch", "table", "dropping"}
VARIABLES state, guard, old, target, version, result

Init ==
    /\ state = "live" /\ guard \in Guards /\ old = 1
    /\ target = 1 /\ version = 0 /\ result = "idle"

Prepare ==
    /\ result = "idle" /\ target = 1
    /\ IF guard = "dropping" THEN state = "dropping" ELSE state = "live"
    /\ result' = "sent"
    /\ UNCHANGED <<state, guard, old, target, version>>

Drop ==
    /\ state = "live" /\ state' = "dropping"
    /\ UNCHANGED <<guard, old, target, version, result>>

Finish ==
    /\ state = "dropping" /\ state' = "free"
    /\ old' = 0 /\ target' = 0
    /\ UNCHANGED <<guard, version, result>>

\* New tables below the free path cause the old guard and target names
\* to reappear as ordinary directories. Creation ids have changed.
Reuse ==
    /\ state = "free" /\ state' = "nested"
    /\ old' = 2 /\ target' = 2 /\ version' = 0
    /\ UNCHANGED <<guard, result>>

Apply ==
    LET present == CASE state = "nested" -> TRUE
                      [] guard = "dropping" -> state = "dropping"
                      [] OTHER -> state = "live"
    IN
    /\ result = "sent" /\ present /\ version = 0
    /\ old = 1 \/ Fault = guard
    /\ version' = 1
    /\ result' = IF target = 1 THEN "applied" ELSE "wrong path"
    /\ UNCHANGED <<state, guard, old, target>>

Next == Prepare \/ Drop \/ Finish \/ Reuse \/ Apply
P0 == result # "wrong path"
=============================================================================
