----------------------------- MODULE DropTable ------------------------------
EXTENDS Naturals

\* Source and destination use different table paths. Each path may be
\* dropped and recreated once. The two tables can share one physical key.
CONSTANT Fault
VARIABLES phase, sourceRecord, destinationRecord, ref, blob, invalidClone, scan

vars == <<phase, sourceRecord, destinationRecord, ref, blob, invalidClone, scan>>
Tables == {"source", "destination"}
Source == phase["source"]
Destination == phase["destination"]

Init ==
    /\ phase = [t \in Tables |-> "live"]
    /\ sourceRecord = "part"
    /\ destinationRecord = FALSE
    /\ ref = FALSE
    /\ blob = TRUE
    /\ invalidClone = FALSE
    /\ scan = "start"

\* A delayed clone has already read the old source and prepared its output.
\* A part with the same name can exist in the next incarnation.
Clone ==
    /\ Destination = "live" /\ ~destinationRecord
    /\ sourceRecord = "part"
    /\ Source = "live" \/ Fault = "NoSourceMarker"
    /\ invalidClone' = (Source # "live")
    /\ destinationRecord' = TRUE
    /\ ref' = TRUE
    /\ UNCHANGED <<phase, sourceRecord, blob, scan>>

\* An ordinary retirement can precede the table drop. The closed-epoch
\* scanner must follow the record from the live set through the log.
Retire ==
    /\ Source = "live" /\ sourceRecord = "part"
    /\ sourceRecord' = "log"
    /\ UNCHANGED <<phase, destinationRecord, ref, blob, invalidClone, scan>>

\* Step 1 invalidates the incarnation marker and transfers ownership to
\* the global registry of dropped tables. No local epoch is left open.
BeginDrop(t) ==
    /\ phase[t] = "live"
    /\ phase' = [phase EXCEPT ![t] = "dropping"]
    /\ UNCHANGED <<sourceRecord, destinationRecord, ref, blob, invalidClone, scan>>

\* Step 2 removes a record together with its outgoing references. Incoming
\* references from other tables have independent lifetimes.
Clear(t) ==
    /\ phase[t] = "dropping"
    /\ phase' = [phase EXCEPT ![t] = "cleared"]
    /\ sourceRecord' = IF t = "source" THEN "absent" ELSE sourceRecord
    /\ destinationRecord' = IF t = "destination" THEN FALSE ELSE destinationRecord
    /\ ref' = IF t = "destination" THEN FALSE ELSE ref
    /\ UNCHANGED <<blob, invalidClone, scan>>

Reuse(t) ==
    /\ phase[t] = "cleared"
    /\ phase' = [phase EXCEPT ![t] = "new"]
    /\ sourceRecord' = IF t = "source" THEN "part" ELSE sourceRecord
    /\ UNCHANGED <<destinationRecord, ref, blob, invalidClone, scan>>

EarlyUnref ==
    /\ Fault = "EarlyDropUnref" /\ Destination = "live" /\ ref
    /\ ref' = FALSE
    /\ UNCHANGED <<phase, sourceRecord, destinationRecord, blob, invalidClone, scan>>

\* The old prefix is still discoverable after path reuse.
CollectDropped ==
    /\ Source # "live" /\ ~ref
    /\ blob' = FALSE
    /\ UNCHANGED <<phase, sourceRecord, destinationRecord, ref, invalidClone, scan>>

\* The old epoch was closed before the run. Its scanner reads the fold,
\* then the removal log. A table drop can erase the record between reads.
Scan ==
    /\ CASE scan = "start" ->
                /\ Source = "live" /\ sourceRecord = "log"
                /\ scan' = "log"
         [] scan = "log" ->
                /\ sourceRecord # "log"
                /\ scan' = "validate"
         [] scan = "validate" ->
                /\ Source = "live" \/ Fault = "NoFinalMarker"
                /\ scan' = "delete"
         [] OTHER -> FALSE
    /\ UNCHANGED <<phase, sourceRecord, destinationRecord, ref, blob, invalidClone>>

Sweep ==
    /\ scan = "delete"
    /\ blob' = FALSE
    /\ UNCHANGED <<phase, sourceRecord, destinationRecord, ref, invalidClone, scan>>

Next ==
    \/ Clone \/ Retire \/ EarlyUnref \/ CollectDropped \/ Scan \/ Sweep
    \/ \E t \in Tables : BeginDrop(t) \/ Clear(t) \/ Reuse(t)

I16 == ~invalidClone
I10 == ref = destinationRecord
I1 == (Source = "live" \/ (Destination = "live" /\ destinationRecord)) => blob
=============================================================================
