--------------------------- MODULE PatchTransfer ----------------------------
EXTENDS Naturals

\* A single row starts at 2. A lightweight update sets it to 99.
\* Moving or detaching the regular part copies only materialized bytes.
\* Both transactions set the same original partition node.
CONSTANT Fault
VARIABLES version, void, source, copy, update, uVersion, saved, move, mVersion, input, retried
Update == <<update, uVersion, saved>>
Move == <<move, mVersion, input, retried>>
Data == <<version, void, source, copy>>

Init ==
    /\ version = 0 /\ void = FALSE /\ source = 2 /\ copy = 0
    /\ update = "read" /\ uVersion = 0 /\ saved = FALSE
    /\ move = "start" /\ mVersion = 0 /\ input = 0 /\ retried = FALSE

\* The patch is prepared. A conflict requires reading the node again,
\* including the void range written by a transfer that won first.
Read ==
    /\ update = "read" /\ uVersion' = version /\ update' = "ready"
    /\ saved' = (void /\ Fault # "StaleContent")
    /\ UNCHANGED <<Data, Move>>

Publish ==
    /\ update = "ready"
    /\ IF uVersion = version
       THEN /\ update' = IF copy = 0 THEN "ack" ELSE "late"
            /\ version' = IF Fault = "SilentPatch" THEN version ELSE version+1
            /\ void' = saved
       ELSE /\ update' = "read" /\ UNCHANGED <<version, void>>
    /\ UNCHANGED <<source, copy, uVersion, saved, Move>>

Pending == update = "ack" /\ source = 2

Materialize ==
    /\ Pending /\ copy = 0
    /\ source' = 99
    /\ UNCHANGED <<version, void, copy, Update, Move>>

Start ==
    /\ move = "start"
    /\ mVersion' = version /\ move' = "look"
    /\ UNCHANGED <<Data, Update, input, retried>>

Look ==
    /\ move = "look"
    /\ input' = source
    /\ move' = IF Pending /\ Fault # "CachedParts" THEN "blocked"
               ELSE IF Fault = "LateMove" THEN "version" ELSE "ready"
    /\ UNCHANGED <<Data, Update, mVersion, retried>>

LateMove ==
    /\ move = "version"
    /\ move' = "ready" /\ mVersion' = version
    /\ UNCHANGED <<Data, Update, input, retried>>

Retry ==
    /\ move = "blocked" /\ ~Pending
    /\ move' = "start"
    /\ UNCHANGED <<Data, Update, input, mVersion, retried>>

Commit ==
    /\ move = "ready"
    /\ IF version = mVersion /\ source = input
       THEN /\ copy' = input /\ move' = "done" /\ void' = TRUE
            /\ version' = IF Fault = "SilentMove" THEN version ELSE version+1
            /\ UNCHANGED retried
       ELSE /\ move' = "start" /\ retried' = TRUE
            /\ UNCHANGED <<version, copy, void>>
    /\ UNCHANGED <<source, Update, mVersion, input>>

Next == Read \/ Publish \/ Materialize \/ Start \/ Look \/ LateMove \/ Retry \/ Commit

Preserved == (update = "ack" /\ copy # 0) => copy = 99
VoidRetained == copy # 0 => void
NoBlockWitness == Fault # "BlockProbe" \/ move # "blocked"
NoRetryWitness == Fault # "RetryProbe" \/ ~(retried /\ copy = 99)
NoMoveWitness == Fault # "MoveProbe" \/ ~(copy = 2 /\ update = "late" /\ void)
=============================================================================
