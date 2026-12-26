----------------------------- MODULE LostMarker ----------------------------
EXTENDS Naturals

\* A creator or a recovery worker lost the reply to its successful
\* multi. Someone else can join or resume the reservation before the
\* original worker resolves. A snapshot can predate allocation or
\* restore the fence consumed by the successful multi.
CONSTANT Fault
VARIABLES operation, path, registered, marker, durable, resolution, fence

Init ==
    /\ operation \in {"create", "reserve"}
    /\ path = IF operation = "create" THEN "table" ELSE "reservation"
    /\ registered = (path = "table") /\ marker = registered
    /\ durable = FALSE /\ resolution = "lost" /\ fence = FALSE

Continue ==
    /\ path # "empty" /\ ~durable
    /\ marker' = TRUE /\ durable' = TRUE
    /\ UNCHANGED <<operation, path, registered, resolution, fence>>

Publish ==
    /\ path = "reservation" /\ durable
    /\ path' = "table" /\ registered' = TRUE
    /\ UNCHANGED <<operation, marker, durable, resolution, fence>>

Rollback ==
    /\ path # "empty" /\ durable
    /\ path' = "empty" /\ registered' = FALSE /\ fence' \in BOOLEAN
    /\ UNCHANGED <<operation, marker, durable, resolution>>

\* A successful revocation rules out a future commit. The marker
\* is still needed for a past one. A reservation needs a path read
\* even when neither registry names it yet.
Resolve ==
    LET byPath == operation = "reserve" /\ Fault # "RegistryOnly"
        found == IF byPath THEN path # "empty" ELSE registered
        revoked == operation = "create" /\ fence
        remove == IF revoked THEN Fault = "DeleteRevoked" ELSE ~found /\ Fault = "DeleteAbsent"
    IN
    /\ resolution = "lost"
    /\ fence' = FALSE
    /\ resolution' = IF revoked THEN "revoked" ELSE IF found THEN "found" ELSE "absent"
    /\ marker' = (marker /\ ~remove)
    /\ UNCHANGED <<operation, path, registered, durable>>

Next == Continue \/ Publish \/ Rollback \/ Resolve
Discoverable == durable => marker
Reserved == path = "reservation" => resolution # "absent"
=============================================================================
