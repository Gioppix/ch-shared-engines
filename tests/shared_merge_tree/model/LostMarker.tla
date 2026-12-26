----------------------------- MODULE LostMarker ----------------------------
EXTENDS Naturals

\* A creator or a recovery worker lost the reply to its successful
\* multi. Someone else can join or resume the reservation before the
\* original worker resolves. The old snapshot predates both fences.
CONSTANT Fault
VARIABLES operation, path, registered, marker, durable, resolution

Init ==
    /\ operation \in {"create", "reserve"}
    /\ path = IF operation = "create" THEN "table" ELSE "reservation"
    /\ registered = (path = "table") /\ marker = registered
    /\ durable = FALSE /\ resolution = "lost"

Continue ==
    /\ path # "empty" /\ ~durable
    /\ marker' = TRUE /\ durable' = TRUE
    /\ UNCHANGED <<operation, path, registered, resolution>>

Publish ==
    /\ path = "reservation" /\ durable
    /\ path' = "table" /\ registered' = TRUE
    /\ UNCHANGED <<operation, marker, durable, resolution>>

Rollback ==
    /\ path # "empty" /\ durable
    /\ path' = "empty" /\ registered' = FALSE
    /\ UNCHANGED <<operation, marker, durable, resolution>>

\* Resolution reads the path of a reservation, even when neither
\* registry names it yet. Neither negative read permits a delete.
Resolve ==
    LET byPath == operation = "reserve" /\ Fault # "RegistryOnly"
        found == IF byPath THEN path # "empty" ELSE registered
    IN
    /\ resolution = "lost"
    /\ resolution' = IF found THEN "found" ELSE "absent"
    /\ marker' = (marker /\ (found \/ Fault # "DeleteAbsent"))
    /\ UNCHANGED <<operation, path, registered, durable>>

Next == Continue \/ Publish \/ Rollback \/ Resolve
Discoverable == durable => marker
Reserved == path = "reservation" => resolution # "absent"
=============================================================================
