----------------------------- MODULE CreateFence ---------------------------
EXTENDS Naturals

\* One statement uses 1 and, after definite failure, 2. A competing
\* server uses 3. The fence numbers are distinct. All random values
\* can be the same. A positive reply includes the successful join.
CONSTANT Fault
Ids == {1, 2, 3}
Key(i) == IF Fault = "RandomOnly" THEN 1 ELSE i
VARIABLES pc, fences, objects, pending, live, cleanup, late

Dropped == {i \in Ids : cleanup[i] \in {"wait", "removed"}}

Init ==
    /\ pc = [i \in Ids |-> "idle"]
    /\ fences = {} /\ objects = {} /\ pending = {}
    /\ live = 0 /\ cleanup = [i \in Ids |-> "none"] /\ late = FALSE

Reserve(i) ==
    /\ pc[i] = "idle"
    /\ i # 2 \/ pc[1] \in {"discarded", "revoked"} \/ (Fault = "EarlyRetry" /\ pc[1] = "lost")
    /\ fences' = fences \cup {i}
    /\ pc' = [pc EXCEPT ![i] = "put"]
    /\ UNCHANGED <<objects, pending, live, cleanup, late>>

Put(i) ==
    /\ pc[i] = "put"
    /\ objects' = objects \cup {Key(i)}
    /\ pc' = [pc EXCEPT ![i] = "send"]
    /\ UNCHANGED <<fences, pending, live, cleanup, late>>

Send(i) ==
    /\ pc[i] = "send"
    /\ pending' = pending \cup {i}
    /\ pc' = [pc EXCEPT ![i] = "sent"]
    /\ UNCHANGED <<fences, objects, live, cleanup, late>>

\* Each delivery either consumes its fence and takes the path
\* atomically, or refuses. A late reply cannot reach the new session.
Deliver(i) ==
    LET wins == live = 0 /\ i \in fences
        answer == IF wins THEN "won" ELSE "refused"
    IN
    /\ i \in pending
    /\ pending' = pending \ {i}
    /\ live' = IF wins THEN i ELSE live
    /\ fences' = IF wins THEN fences \ {i} ELSE fences
    /\ late' = (late \/ (wins /\ i = 1 /\ pc[2] = "won" /\ cleanup[2] # "none"))
    /\ IF pc[i] = "sent"
       THEN \E reply \in {answer, "lost"} : pc' = [pc EXCEPT ![i] = reply]
       ELSE UNCHANGED pc
    /\ UNCHANGED <<objects, cleanup>>

Timeout(i) ==
    /\ pc[i] = "sent" /\ pc' = [pc EXCEPT ![i] = "lost"]
    /\ UNCHANGED <<fences, objects, pending, live, cleanup, late>>

Expire(i) ==
    /\ i \in fences /\ pc[i] \in {"sent", "lost"}
    /\ pc' = [pc EXCEPT ![i] = "lost"]
    /\ fences' = fences \ {i} /\ pending' = pending \ {i}
    /\ UNCHANGED <<objects, live, cleanup, late>>

\* Repeat the multi after losing its first reply. The fence may have
\* been consumed and the refusal concerns only this second send.
Repeat(i) ==
    /\ Fault = "Resend" /\ pc[i] = "lost" /\ i \notin pending
    /\ pc' = [pc EXCEPT ![i] = "send"]
    /\ UNCHANGED <<fences, objects, pending, live, cleanup, late>>

Revoke(i) ==
    /\ pc[i] = "lost"
    /\ fences' = IF Fault = "NoRevoke" THEN fences ELSE fences \ {i}
    /\ pc' = [pc EXCEPT ![i] =
         IF i \in fences /\ Fault # "NoRevoke" THEN "revoked" ELSE "check"]
    /\ objects' = IF i \in fences /\ Fault = "DeleteRevoked" THEN objects \ {Key(i)} ELSE objects
    /\ UNCHANGED <<pending, live, cleanup, late>>

\* A single read after sync covers both registries. A split read
\* can miss the transfer if it visits dropped_tables first.
Lookup(i) ==
    /\ pc[i] = "check"
    /\ pc' = [pc EXCEPT ![i] =
         IF Fault = "NoSync" THEN "discarded"
         ELSE IF i \in Dropped /\ Fault # "SkipDropped" THEN "known"
         ELSE IF Fault = "SplitLookup" THEN "live only"
         ELSE IF i = live THEN "known"
         ELSE "discarded"]
    /\ UNCHANGED <<fences, objects, pending, live, cleanup, late>>

SecondRead(i) ==
    /\ pc[i] = "live only"
    /\ pc' = [pc EXCEPT ![i] = IF live = i THEN "known" ELSE "discarded"]
    /\ UNCHANGED <<fences, objects, pending, live, cleanup, late>>

\* Only the original refusal permits deletion. Revocation after a lost
\* reply permits another attempt but leaves the object in place.
Discard(i) ==
    /\ pc[i] = "refused"
    /\ objects' = objects \ {Key(i)} /\ fences' = fences \ {i}
    /\ pc' = [pc EXCEPT ![i] = "discarded"]
    /\ UNCHANGED <<pending, live, cleanup, late>>

\* A different server may have joined and dropped the table before
\* the creator resolves. Collection removes the last evidence.
Drop ==
    /\ live # 0 /\ live' = 0 /\ cleanup' = [cleanup EXCEPT ![live] = "wait"]
    /\ UNCHANGED <<pc, fences, pending, objects, late>>

\* Cleanup starts after the quiet period. The registry remains visible
\* until the table object has been deleted.
Delete(i) ==
    /\ cleanup[i] = "wait"
    /\ objects' = objects \ {Key(i)}
    /\ cleanup' = [cleanup EXCEPT ![i] = "removed"]
    /\ UNCHANGED <<pc, fences, pending, live, late>>

Collect(i) ==
    /\ cleanup[i] = "removed" \/ (Fault = "RegistryFirst" /\ cleanup[i] = "wait")
    /\ cleanup' = [cleanup EXCEPT ![i] = "done"]
    /\ UNCHANGED <<pc, fences, pending, objects, live, late>>

Next ==
    \/ Drop
    \/ \E i \in Ids : Reserve(i) \/ Put(i) \/ Send(i) \/ Deliver(i)
           \/ Timeout(i) \/ Expire(i) \/ Repeat(i) \/ Revoke(i)
           \/ Lookup(i) \/ SecondRead(i) \/ Discard(i) \/ Delete(i) \/ Collect(i)

Marker == \A i \in Ids :
    /\ i = live \/ cleanup[i] = "wait" => Key(i) \in objects
    /\ cleanup[i] \in {"removed", "done"} => Key(i) \notin objects
NoOverlap == pc[2] # "idle" => 1 \notin (pending \cap fences)
OneAttempt == \A i \in Ids : pc[i] \in {"discarded", "revoked", "won", "known"} => i \notin (pending \cap fences)
Recognized == \A i \in Ids : pc[i] \in {"discarded", "revoked"} => i # live /\ i \notin Dropped
Retained == \A i \in Ids : pc[i] = "revoked" => Key(i) \in objects
AfterDrop == ~late
=============================================================================
