----------------------------- MODULE PositionOrder -------------------------
EXTENDS Naturals

\* Entry 1 merges the sources without changing rows. The replica
\* applies it but keeps reading the sources until the switch. Entry 2
\* drops the output. The numbers also name the parts each entry removes.
\* One unresolved attempt holds the position below entry 1.
CONSTANT Fault
Entries == {1, 2}
VARIABLES applied, serving, held, unresolved, version, position, delayed, phase, known, pins, trimmed

InUse ==
    {n \in held : n <= applied}
    \cup IF applied >= 1 /\ serving = 1 /\ Fault # "NoDeferredPin" THEN {1} ELSE {}
Snapshot(use) == [low |-> IF unresolved /\ Fault # "NoFloor" THEN 0 ELSE applied,
                  inUse |-> use,
                  mark |-> IF unresolved /\ (Fault # "EarlyMark" \/ applied = 0) THEN 0 ELSE 1]

Init ==
    /\ applied = 0 /\ serving = 1 /\ held = {} /\ unresolved = TRUE
    /\ version = 0 /\ position = Snapshot({}) /\ delayed = {}
    /\ phase = "first" /\ known = 0 /\ pins = {} /\ trimmed = {}

Apply ==
    /\ applied < 2 /\ applied' = applied + 1
    /\ applied = 0 \/ serving = 2 \/ Fault = "SkipSwitch"
    /\ serving' = IF serving = 2 THEN 0 ELSE serving
    /\ UNCHANGED <<held, unresolved, version, position, delayed, phase, known, pins, trimmed>>

Switch ==
    /\ applied = 1 /\ serving = 1 /\ serving' = 2
    /\ UNCHANGED <<applied, held, unresolved, version, position, delayed, phase, known, pins, trimmed>>

Query ==
    /\ serving # 0 /\ held' = held \cup {serving}
    /\ UNCHANGED <<applied, serving, unresolved, version, position, delayed, phase, known, pins, trimmed>>

Release ==
    /\ \E n \in held : held' = held \ {n}
    /\ UNCHANGED <<applied, serving, unresolved, version, position, delayed, phase, known, pins, trimmed>>

Resolve ==
    /\ unresolved /\ unresolved' = FALSE
    /\ UNCHANGED <<applied, serving, held, version, position, delayed, phase, known, pins, trimmed>>

\* The first client times out. Delivery can precede the new session's
\* sync, race its next request or never happen.
Send ==
    /\ phase = "first" /\ delayed' = {Snapshot(InUse)} /\ phase' = "reconnect"
    /\ UNCHANGED <<applied, serving, held, unresolved, version, position, known, pins, trimmed>>

Deliver ==
    /\ \E value \in delayed :
         /\ version = 0 \/ Fault = "NoCAS"
         /\ position' = value
    /\ version' = version + 1 /\ delayed' = {}
    /\ UNCHANGED <<applied, serving, held, unresolved, phase, known, pins, trimmed>>

SyncRead ==
    /\ phase = "reconnect" /\ phase' = "second" /\ known' = version
    /\ UNCHANGED <<applied, serving, held, unresolved, version, position, delayed, pins, trimmed>>

Sample ==
    /\ phase = "second" /\ phase' = "write" /\ pins' = InUse
    /\ UNCHANGED <<applied, serving, held, unresolved, version, position, delayed, known, trimmed>>

Write ==
    /\ phase = "write" /\ known = version
    /\ position' = Snapshot(IF Fault = "SplitLock" THEN pins ELSE InUse)
    /\ version' = version + 1 /\ phase' = "done"
    /\ UNCHANGED <<applied, serving, held, unresolved, delayed, known, pins, trimmed>>

Clean ==
    /\ \E n \in Entries \ (trimmed \cup position.inUse) :
         /\ n <= position.low
         /\ trimmed' = trimmed \cup {n}
    /\ UNCHANGED <<applied, serving, held, unresolved, version, position, delayed, phase, known, pins>>

Next == Apply \/ Switch \/ Query \/ Release \/ Resolve \/ Send \/ Deliver \/ SyncRead \/ Sample \/ Write \/ Clean

I1 == trimmed \cap (held \cup {serving}) = {}
I12 == applied = 2 => serving = 0
PinRetained == trimmed \cap position.inUse = {}
I13 == \A n \in trimmed : n <= position.low
I20 == unresolved => 1 \notin trimmed
MarkSafe == unresolved => position.mark = 0
=============================================================================
