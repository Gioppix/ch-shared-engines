----------------------------- MODULE PositionOrder -------------------------
EXTENDS Naturals

\* Two successive removals, a query on each original part and an
\* unresolved commit at entry 1. A position write can outlive a timeout,
\* the reconnect and the next successful write.
CONSTANT Fault
Entries == {1, 2}
VARIABLES applied, held, unresolved, version, position, delayed, phase, known, pins, trimmed

InUse == {n \in held : n <= applied}
Snapshot(use) == [low |-> IF unresolved /\ Fault # "NoFloor" THEN 0 ELSE applied,
                  inUse |-> use, mark |-> IF unresolved THEN 0 ELSE 1]

Init ==
    /\ applied = 0 /\ held = Entries /\ unresolved = TRUE
    /\ version = 0 /\ position = Snapshot({}) /\ delayed = {}
    /\ phase = "first" /\ known = 0 /\ pins = {} /\ trimmed = {}

Apply ==
    /\ applied < 2 /\ applied' = applied + 1
    /\ UNCHANGED <<held, unresolved, version, position, delayed, phase, known, pins, trimmed>>

Release ==
    /\ \E n \in held : held' = held \ {n}
    /\ UNCHANGED <<applied, unresolved, version, position, delayed, phase, known, pins, trimmed>>

Resolve ==
    /\ unresolved /\ unresolved' = FALSE
    /\ UNCHANGED <<applied, held, version, position, delayed, phase, known, pins, trimmed>>

\* The first client times out. Delivery can precede the new session's
\* sync, race its next request or never happen.
Send ==
    /\ phase = "first" /\ delayed' = {Snapshot(InUse)} /\ phase' = "reconnect"
    /\ UNCHANGED <<applied, held, unresolved, version, position, known, pins, trimmed>>

Deliver ==
    /\ \E value \in delayed :
         /\ version = 0 \/ Fault = "NoCAS"
         /\ position' = value
    /\ version' = version + 1 /\ delayed' = {}
    /\ UNCHANGED <<applied, held, unresolved, phase, known, pins, trimmed>>

SyncRead ==
    /\ phase = "reconnect" /\ phase' = "second" /\ known' = version
    /\ UNCHANGED <<applied, held, unresolved, version, position, delayed, pins, trimmed>>

Sample ==
    /\ phase = "second" /\ phase' = "write" /\ pins' = InUse
    /\ UNCHANGED <<applied, held, unresolved, version, position, delayed, known, trimmed>>

Write ==
    /\ phase = "write" /\ known = version
    /\ position' = Snapshot(IF Fault = "SplitLock" THEN pins ELSE InUse)
    /\ version' = version + 1 /\ phase' = "done"
    /\ UNCHANGED <<applied, held, unresolved, delayed, known, pins, trimmed>>

Clean ==
    /\ \E n \in Entries \ (trimmed \cup position.inUse) :
         /\ n <= position.low
         /\ trimmed' = trimmed \cup {n}
    /\ UNCHANGED <<applied, held, unresolved, version, position, delayed, phase, known, pins>>

Next == Apply \/ Release \/ Resolve \/ Send \/ Deliver \/ SyncRead \/ Sample \/ Write \/ Clean

I1 == trimmed \cap held = {}
I13 == \A n \in trimmed : n <= position.low
I20 == unresolved => 1 \notin trimmed
=============================================================================
