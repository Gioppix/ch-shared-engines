----------------------------- MODULE Recovery -------------------------------
EXTENDS Environment

\* One confirmed job fence, one durable output, one Keeper request. Entry
\* 1 is the job's commit. Entry 2 represents a later unrelated commit so
\* the first entry can be trimmed without losing the log head.
CONSTANT Fault
VARIABLES finalEpoch, client, fence, closed, observed, head, applied, trimmed, blob, abandoned

state == <<finalEpoch, client, fence, closed, observed, head, applied, trimmed, blob, abandoned>>
writer == "writer"
job == [session |-> <<writer, 1>>, op |-> "commit"]
Connected == Session(writer) \in live
\* Abstract away the transfer of the liveness marker between overlapping
\* sessions. The cleaner observes inactivity only after both expire.
Active == live # {}
Pending == client \in {"sent", "timeout", "scan", "empty", "batch"}
Position == IF Pending /\ Fault # "NoFloor" THEN 0 ELSE applied

Init ==
    /\ EnvInit
    /\ finalEpoch = "none"
    /\ client = "prepared"
    /\ fence = "own"
    /\ closed = FALSE
    /\ observed = 0
    /\ head = 0 /\ applied = 0 /\ trimmed = FALSE
    /\ blob = TRUE /\ abandoned = FALSE

Submit ==
    /\ client = "prepared" /\ ~closed
    /\ Send(job)
    /\ client' = "sent"
    /\ UNCHANGED <<finalEpoch, fence, closed, observed, head, applied, trimmed, blob, abandoned>>

\* Each check and effect belongs to the same multi. Epoch and job
\* identity are persistent and ephemeral barriers respectively.
Matches == fence = "own" \/ (fence = "successor" /\ Fault = "ReuseFence")
Commit ==
    LET ok == (~closed \/ Fault = "IgnoreEpoch") /\ (Matches \/ Fault = "NoConsume")
    IN  /\ Respond(job, IF ok THEN "ok" ELSE "rejected")
        /\ head' = IF ok THEN 1 ELSE head
        /\ fence' = IF ok /\ Fault # "NoConsume" THEN "none" ELSE fence
        /\ UNCHANGED <<finalEpoch, client, closed, observed, applied, trimmed, blob, abandoned>>

Ack ==
    /\ client = "sent"
    /\ Receive(job, "ok")
    /\ client' = "ack"
    /\ UNCHANGED <<finalEpoch, fence, closed, observed, head, applied, trimmed, blob, abandoned>>

Timeout ==
    /\ client = "sent"
    /\ client' = "timeout"
    /\ UNCHANGED <<finalEpoch, env, fence, closed, observed, head, applied, trimmed, blob, abandoned>>

\* Recovery from a live session. ZNONODE only proves no further commit
\* using this fence is possible. It says nothing about a past commit.
Resolve ==
    /\ client = "timeout" /\ Connected /\ ~closed
    /\ IF Fault = "AssumeExpired" /\ Session(writer) # job.session
       THEN /\ client' = "scan"
            /\ UNCHANGED <<fence, abandoned>>
       ELSE IF Matches
            THEN /\ fence' = "none" /\ abandoned' = TRUE /\ client' = "done"
            ELSE /\ UNCHANGED fence
                 /\ abandoned' = (Fault = "AssumeAbsent")
                 /\ client' = IF abandoned' THEN "done" ELSE "scan"
    /\ UNCHANGED <<finalEpoch, env, closed, observed, head, applied, trimmed, blob>>

\* First read after the barrier. A later batch must fetch the job
\* entry, if any. Nothing in the first batch matches the attempt.
Scan ==
    /\ client = "scan" /\ Connected /\ ~closed
    /\ \E prefix \in IF Fault = "NoScanSync" /\ epoch[writer] = 2 /\ applied = 0
                     THEN {0, head} ELSE {head} :
          client' = IF prefix = 0 THEN "empty" ELSE "batch"
    /\ UNCHANGED <<finalEpoch, env, fence, closed, observed, head, applied, trimmed, blob, abandoned>>

\* Closure may let a cleaner remove a batch between these reads.
\* A missing entry and a missing epoch each preclude a negative answer.
FinishScan ==
    /\ client \in {"empty", "batch"} /\ Connected
    /\ IF client = "batch" /\ ~trimmed
       THEN /\ client' = "ack"
            /\ UNCHANGED <<finalEpoch, abandoned>>
       ELSE IF ((closed /\ Fault # "SkipFinalEpoch") \/ trimmed)
               /\ ~(trimmed /\ Fault = "BlindScan")
            THEN /\ client' = "unknown"
                 /\ UNCHANGED <<finalEpoch, abandoned>>
            ELSE /\ client' = "done" /\ abandoned' = TRUE
                 /\ finalEpoch' = IF closed THEN "closed" ELSE "open"
    /\ UNCHANGED <<env, fence, closed, observed, head, applied, trimmed, blob>>

\* A different worker acquires the same target under a fresh attempt ID.
Reassign ==
    /\ fence = "none" /\ head = 0
    /\ fence' = "successor"
    /\ UNCHANGED <<finalEpoch, env, client, closed, observed, head, applied, trimmed, blob, abandoned>>

Advance ==
    /\ head = 1
    /\ head' = 2
    /\ UNCHANGED <<finalEpoch, env, client, fence, closed, observed, applied, trimmed, blob, abandoned>>

Apply ==
    /\ ~closed /\ writer \in online /\ applied < head
    /\ applied' = applied + 1
    /\ UNCHANGED <<finalEpoch, env, client, fence, closed, observed, head, trimmed, blob, abandoned>>

Trim ==
    /\ head = 2
    /\ closed \/ Position >= 1 \/ Fault = "TrimHead"
    /\ trimmed' = TRUE
    /\ UNCHANGED <<finalEpoch, env, client, fence, closed, observed, head, applied, blob, abandoned>>

SessionLoss ==
    LET owner == IF Fault = "CurrentOwner" THEN Session(writer) ELSE job.session IN
    \E s \in live :
        /\ Expire(s)
        /\ fence' = IF (s = owner \/ Fault = "AnyExpiry") /\ fence = "own" THEN "none" ELSE fence
        /\ UNCHANGED <<finalEpoch, client, closed, observed, head, applied, trimmed, blob, abandoned>>

Reconnect ==
    /\ ~closed /\ writer \in online
    /\ Connect(writer)
    \* A reconnect changes the epoch child version even if the new
    \* session expires before the cleaner runs again.
    /\ observed' = IF Fault \in {"StaleClose", "RecursiveClose"} THEN observed ELSE 0
    /\ client' = IF client \in {"empty", "batch"} THEN "scan" ELSE client
    /\ UNCHANGED <<finalEpoch, fence, closed, head, applied, trimmed, blob, abandoned>>

Stop ==
    /\ Crash(writer)
    \* Lose local work. No new position can be published after the crash.
    /\ applied' = Position
    /\ client' = "down"
    /\ UNCHANGED <<finalEpoch, fence, closed, observed, head, trimmed, blob, abandoned>>

\* The inactivity interval has elapsed. Recovery can still race the multi.
ObserveInactive ==
    /\ ~Active /\ ~closed
    /\ observed' = epoch[writer]
    /\ UNCHANGED <<finalEpoch, env, client, fence, closed, head, applied, trimmed, blob, abandoned>>

Close ==
    /\ observed # 0 /\ ~closed
    /\ ~Active \/ Fault = "RecursiveClose"
    /\ closed' = TRUE
    /\ UNCHANGED <<finalEpoch, env, client, fence, observed, head, applied, trimmed, blob, abandoned>>

\* A replacement by the same server closes the old epoch without
\* waiting for its session to die. Zero distinguishes this case from
\* a cleaner acting on a positive observation generation.
Replace ==
    /\ Active /\ ~closed
    /\ closed' = TRUE /\ observed' = 0
    /\ UNCHANGED <<finalEpoch, env, client, fence, head, applied, trimmed, blob, abandoned>>

Sweep ==
    /\ abandoned \/ (head = 0 /\ (closed \/ Fault = "SweepOpen"))
    /\ blob' = FALSE
    /\ UNCHANGED <<finalEpoch, env, client, fence, closed, observed, head, applied, trimmed, abandoned>>

Next ==
    \/ Submit \/ Commit \/ Ack \/ Timeout \/ Resolve \/ Scan \/ FinishScan \/ Reassign
    \/ Advance \/ Apply \/ Trim \/ SessionLoss \/ Reconnect \/ Stop
    \/ ObserveInactive \/ Close \/ Replace \/ Sweep
    \/ /\ LoseRequest \/ LoseReply
       /\ UNCHANGED state

FinalProof == finalEpoch # "closed"
I5 == abandoned => head = 0
I1 == head > 0 => blob
I13 == trimmed => closed \/ applied >= 1
I20 == (Pending /\ ~closed) => ~trimmed
CleanerRespectsActive == (closed /\ observed # 0) => ~Active
FreshClosure == (closed /\ observed # 0) => observed = epoch[writer]
NoReplacementWitness == Fault # "ReplaceProbe" \/ ~(closed /\ Active /\ job \in requests)
FenceLifetime ==
    /\ fence = "own" => job.session \in live
    /\ (client = "prepared" /\ job.session \in live) => fence = "own"
=============================================================================
