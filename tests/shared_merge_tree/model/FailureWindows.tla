--------------------------- MODULE FailureWindows ---------------------------
EXTENDS Environment

\* A single-use test fixture for the environment. The writer has a revocable
\* reservation for one key. A second node may pin one published snapshot.
CONSTANTS Fault, Probe
ASSUME /\ Nodes = {"writer", "reader"}
       /\ Fault \in {"None", "Rollback", "Unfenced", "FastClock", "StaleReader",
                     "OneSweep", "RevokeAck", "LostWorker", "ExpiredCommit"}
       /\ Probe \in {"None", "ReconnectProbe", "RestartProbe", "CrashProbe"}
VARIABLES client, part, blob, swept, pinTime, readResult
VARIABLES acked, landedWhileDown, expiredCommit

writer == "writer"
reader == "reader"
Put == [session |-> <<writer, 1>>, op |-> "put"]
Publish(i) == [session |-> <<writer, i>>, op |-> "publish"]
Messages == {Put} \cup {Publish(i) : i \in 1..MaxSession}
application == <<client, part, blob, swept, pinTime, readResult>>
history == <<acked, landedWhileDown, expiredCommit>>
vars == <<env, application, history>>

Init ==
    /\ EnvInit
    /\ acked = FALSE /\ landedWhileDown = FALSE /\ expiredCommit = FALSE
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

ReceivePut ==
    /\ Receive(Put, "ok")
    /\ Fault # "LostWorker" \/ Put.session = Session(writer)

Uploaded ==
    /\ client = "uploading"
    /\ ReceivePut
    /\ client' = "ready"
    /\ UNCHANGED <<part, blob, swept, pinTime, readResult>>

IssuePublish ==
    /\ client = "ready"
    /\ Send(Publish(epoch[writer]))
    /\ client' = "publishing"
    /\ UNCHANGED <<part, blob, swept, pinTime, readResult>>

\* The publication and the ownership check are one Keeper write.
Commit(r) ==
    LET allowed == /\ r.session \in live \/ Fault = "ExpiredCommit"
                   /\ part = "reserved" \/ Fault = "Unfenced"
    IN  /\ Respond(r, IF allowed THEN "ok" ELSE "rejected")
        /\ part' = IF allowed THEN "active" ELSE part
        /\ UNCHANGED <<client, blob, swept, pinTime, readResult>>

HandleReply ==
    /\ client = "publishing"
    /\ \E result \in {"ok", "rejected"} :
        /\ Receive(Publish(epoch[writer]), result)
        /\ client' = IF result = "ok" THEN "ack" ELSE "rejected"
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
    /\ part = "reserved" \/ (Fault = "RevokeAck" /\ part = "active")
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
    /\ readResult' = IF blob THEN "ok" ELSE IF Fault = "StaleReader" THEN "missing" ELSE "cancelled"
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
    /\ UNCHANGED <<env, client, part, pinTime, readResult, history>>

Next ==
    \/ /\ Store
       /\ landedWhileDown' = (landedWhileDown \/ writer \notin online)
       /\ UNCHANGED <<acked, expiredCommit>>
    \/ /\ HandleReply
       /\ acked' = (acked \/ client' = "ack")
       /\ UNCHANGED <<landedWhileDown, expiredCommit>>
    \/ \E r \in requests :
        /\ r.op = "publish" /\ Commit(r)
        /\ expiredCommit' = (expiredCommit \/ (part' = "active" /\ r.session \notin live))
        /\ UNCHANGED <<acked, landedWhileDown>>
    \/ /\ \/ IssuePut \/ Uploaded \/ IssuePublish \/ Timeout \/ StopWriter
          \/ Reconnect \/ Recover \/ Revoke \/ RollbackUnknown
          \/ Pin \/ Resume \/ StopReader \/ Drop
       /\ UNCHANGED history
    \/ Sweep
    \/ /\ LoseRequest \/ LoseReply \/ Tick \/ (\E s \in live : Expire(s))
       /\ UNCHANGED <<application, history>>

Spec == Init /\ [][Next]_vars /\ WF_vars(Sweep)

TypeOK ==
    /\ EnvTypeOK
    /\ requests \subseteq Messages
    /\ replies \subseteq (Messages \X {"ok", "rejected"})
    /\ client \in {"new", "uploading", "ready", "publishing", "ack", "rejected", "unknown", "down", "recovering", "restarted"}
    /\ part \in {"reserved", "active", "retired", "aborted"}
    /\ blob \in BOOLEAN
    /\ swept \in BOOLEAN
    /\ pinTime \in (-1)..MaxTime
    /\ readResult \in {"idle", "paused", "ok", "cancelled", "missing", "down"}

ActiveHasBlob == part = "active" => blob
PinHasBlob == Protected => blob
NoMissingRead == readResult # "missing"
SessionWasLive == ~expiredCommit
AckWasPublished == acked => part \in {"active", "retired"}
CallbackRouting ==
    /\ (client = "uploading" /\ <<Put, "ok">> \in replies) => ENABLED ReceivePut
    /\ client = "restarted" => ~ENABLED ReceivePut
\* Negate each witness to get a counterexample proving reachability.
NoCallbackWitness ==
    /\ Probe = "ReconnectProbe" => ~(client = "ack" /\ epoch[writer] = 2)
    /\ Probe = "RestartProbe" => ~(client = "restarted" /\ <<Put, "ok">> \in replies)
    /\ Probe = "CrashProbe" => ~landedWhileDown
EventuallyCollected == Released ~> ~blob
=============================================================================
