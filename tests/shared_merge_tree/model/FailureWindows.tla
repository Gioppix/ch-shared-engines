--------------------------- MODULE FailureWindows ---------------------------
EXTENDS Environment

\* A single-use test fixture for the environment. The writer has a revocable
\* reservation for one key. A second node may pin one published snapshot.
CONSTANT Fault
VARIABLES client, part, blob, swept, pinTime, readResult

writer == "writer"
reader == "reader"
Put == [session |-> <<writer, 1>>, op |-> "put"]
Publish == [session |-> <<writer, 1>>, op |-> "publish"]
application == <<client, part, blob, swept, pinTime, readResult>>
vars == <<env, application>>

Init ==
    /\ EnvInit
    /\ client = "new"
    /\ part = "reserved"
    /\ blob = FALSE
    /\ swept = FALSE
    /\ pinTime = -1
    /\ readResult = "idle"

IssuePut ==
    /\ client = "new"
    /\ Send(Put)
    /\ client' = "uploading"
    /\ UNCHANGED <<part, blob, swept, pinTime, readResult>>

Store ==
    /\ Respond(Put, "ok")
    /\ blob' = TRUE
    /\ UNCHANGED <<client, part, swept, pinTime, readResult>>

Uploaded ==
    /\ client = "uploading"
    /\ Receive(Put, "ok")
    /\ client' = "ready"
    /\ UNCHANGED <<part, blob, swept, pinTime, readResult>>

IssuePublish ==
    /\ client = "ready"
    /\ Send(Publish)
    /\ client' = "publishing"
    /\ UNCHANGED <<part, blob, swept, pinTime, readResult>>

\* The publication and the ownership check are one Keeper write.
Commit ==
    LET allowed == /\ Publish.session \in live
                   /\ (part = "reserved" \/ Fault = "Unfenced")
    IN  /\ Respond(Publish, IF allowed THEN "ok" ELSE "rejected")
        /\ part' = IF allowed THEN "active" ELSE part
        /\ UNCHANGED <<client, blob, swept, pinTime, readResult>>

Acknowledged ==
    /\ client = "publishing"
    /\ Receive(Publish, "ok")
    /\ client' = "ack"
    /\ UNCHANGED <<part, blob, swept, pinTime, readResult>>

\* Timeout leaves the channel intact. A replacement writer can recover
\* even while a request from the first session is still on the wire.
Timeout ==
    /\ client \in {"uploading", "publishing"}
    /\ client' = "unknown"
    /\ UNCHANGED <<env, part, blob, swept, pinTime, readResult>>

StopWriter ==
    /\ Crash(writer)
    /\ client' = "down"
    /\ UNCHANGED <<part, blob, swept, pinTime, readResult>>

\* Another thread renews the Keeper session while an upload is in flight.
Reconnect ==
    /\ client = "uploading"
    /\ Session(writer) \notin live
    /\ Connect(writer)
    /\ UNCHANGED application

Recover ==
    /\ client \in {"down", "unknown"}
    /\ Connect(writer)
    /\ client' = IF client = "down" THEN "restarted" ELSE "recovering"
    /\ UNCHANGED <<part, blob, swept, pinTime, readResult>>

\* An independent worker can revoke an outstanding reservation. It cannot
\* revoke a publication that already won the race.
Revoke ==
    /\ client \in {"restarted", "recovering"}
    /\ part = "reserved"
    /\ part' = "aborted"
    /\ UNCHANGED <<env, client, blob, swept, pinTime, readResult>>

RollbackUnknown ==
    /\ Fault = "Rollback"
    /\ client = "unknown"
    /\ part = "active"
    \* A timeout cannot consume the reply, so this also requires LoseReply.
    /\ replies = {}
    /\ blob' = FALSE
    /\ UNCHANGED <<env, client, part, swept, pinTime, readResult>>

Drop ==
    /\ part = "active"
    /\ part' = "retired"
    /\ UNCHANGED <<env, client, blob, swept, pinTime, readResult>>

Pin ==
    /\ reader \in online
    /\ Session(reader) \in live
    /\ readResult = "idle"
    /\ part = "active"
    /\ pinTime' = now
    /\ readResult' = "paused"
    /\ UNCHANGED <<env, client, part, blob, swept>>

Protected == pinTime >= 0 /\ Session(reader) \in live

\* The cached snapshot can outlive a drop and the reader's session.
Resume ==
    /\ reader \in online
    /\ readResult = "paused"
    /\ readResult' = IF Protected \/ Fault = "StaleReader"
                     THEN IF blob THEN "ok" ELSE "missing"
                     ELSE "cancelled"
    /\ pinTime' = -1
    /\ UNCHANGED <<env, client, part, blob, swept>>

StopReader ==
    /\ Crash(reader)
    /\ readResult' = "down"
    \* A pin left by a dead reader lasts until session expiry.
    /\ UNCHANGED <<client, part, blob, swept, pinTime>>

Released == part \in {"aborted", "retired"} /\ ~Protected

Sweep ==
    /\ part \in {"aborted", "retired"}
    /\ ~Protected \/ (Fault = "FastClock" /\ \E t \in ClockReadings : t > pinTime + 1)
    /\ ~swept \/ (blob /\ Fault # "OneSweep")
    /\ swept' = TRUE
    /\ blob' = FALSE
    /\ UNCHANGED <<env, client, part, pinTime, readResult>>

Next ==
    \/ IssuePut \/ Store \/ Uploaded \/ IssuePublish \/ Commit \/ Acknowledged
    \/ Timeout \/ StopWriter \/ Reconnect \/ Recover \/ Revoke \/ RollbackUnknown
    \/ Pin \/ Resume \/ StopReader \/ Drop \/ Sweep
    \/ /\ LoseRequest \/ LoseReply \/ Tick \/ (\E s \in live : Expire(s))
       /\ UNCHANGED application

Spec == Init /\ [][Next]_vars /\ WF_vars(Sweep)

TypeOK ==
    /\ EnvTypeOK
    /\ requests \subseteq {Put, Publish}
    /\ replies \subseteq ({Put, Publish} \X {"ok", "rejected"})
    /\ client \in {"new", "uploading", "ready", "publishing", "ack", "unknown", "down", "recovering", "restarted"}
    /\ part \in {"reserved", "active", "retired", "aborted"}
    /\ blob \in BOOLEAN
    /\ swept \in BOOLEAN
    /\ pinTime \in (-1)..MaxTime
    /\ readResult \in {"idle", "paused", "ok", "cancelled", "missing", "down"}

ActiveHasBlob == part = "active" => blob
PinHasBlob == Protected => blob
NoMissingRead == readResult # "missing"
AckWasPublished == client = "ack" => part \in {"active", "retired"}
CallbackRouting ==
    /\ (client = "uploading" /\ <<Put, "ok">> \in replies) => ENABLED Receive(Put, "ok")
    /\ client = "restarted" => ~ENABLED Receive(Put, "ok")
\* Negate each witness to get a counterexample proving reachability.
NoCallbackWitness ==
    /\ Fault = "ReconnectProbe" => ~(client = "ready" /\ epoch[writer] = 2)
    /\ Fault = "RestartProbe" => ~(client = "restarted" /\ <<Put, "ok">> \in replies)
EventuallyCollected == Released ~> ~blob
=============================================================================
