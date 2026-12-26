----------------------------- MODULE FirstBase -----------------------------
EXTENDS Naturals

\* An earlier counter 0 keeps the mark at 0. Counter 1 can commit,
\* disappear and be trimmed before activation. Its duplicate PUT can
\* still land after the snapshot. One other old writer can stay idle.
CONSTANT Fault
Epochs == {"writer", "idle"}
VARIABLES opened, state, old, base, delayed, blob, offered

Init ==
    /\ opened = Epochs /\ state = "off" /\ old = "pending"
    /\ base = "none" /\ delayed = TRUE /\ blob = TRUE /\ offered = FALSE

Commit ==
    /\ "writer" \in opened /\ old = "pending" /\ old' = "committed"
    /\ UNCHANGED <<opened, state, base, delayed, blob, offered>>

Drop ==
    /\ old = "committed" /\ state = "off" /\ old' = "removed"
    /\ UNCHANGED <<opened, state, base, delayed, blob, offered>>

Trim ==
    /\ old = "removed" /\ state = "off"
    /\ old' = "trimmed" /\ blob' = FALSE
    /\ UNCHANGED <<opened, state, base, delayed, offered>>

Start ==
    /\ state = "off" /\ state' = "starting"
    /\ UNCHANGED <<opened, old, base, delayed, blob, offered>>

Rotate(e) ==
    /\ state = "starting" /\ e \in opened
    /\ opened' = opened \ {e}
    /\ UNCHANGED <<state, old, base, delayed, blob, offered>>

Snapshot ==
    /\ state = "starting" /\ base = "none"
    /\ opened = {} \/ Fault = "OpenBase"
    /\ base' = IF "writer" \notin opened THEN "closed"
               ELSE IF old \in {"committed", "removed"} THEN "known" ELSE "unknown"
    /\ UNCHANGED <<opened, state, old, delayed, blob, offered>>

Activate ==
    /\ state = "starting" /\ base # "none" /\ state' = "on"
    /\ UNCHANGED <<opened, old, base, delayed, blob, offered>>

LatePut ==
    /\ delayed /\ delayed' = FALSE /\ blob' = TRUE
    /\ UNCHANGED <<opened, state, old, base, offered>>

Offer ==
    /\ state = "on" /\ base = "unknown" /\ blob
    /\ offered' = TRUE
    /\ UNCHANGED <<opened, state, old, base, delayed, blob>>

Next ==
    \/ Commit \/ Drop \/ Trim \/ Start \/ Snapshot \/ Activate \/ LatePut \/ Offer
    \/ \E e \in opened : Rotate(e)

I25 == offered => old # "trimmed"
=============================================================================
