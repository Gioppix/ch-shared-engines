----------------------------- MODULE MultiFence ----------------------------
EXTENDS Environment

\* A single Keeper multi uses two block numbers and one independent
\* attempts node. A partition drop can revoke just one block.
CONSTANT Fault
Blocks == {1, 2}
writer == "writer"
request == [session |-> <<writer, 1>>, op |-> "replace"]
Active == Session(writer) \in live
VARIABLES client, attempt, locks, revoked, committed, exposed
local == <<client, attempt, locks, revoked, committed, exposed>>

Init ==
    /\ EnvInit /\ client = "prepared" /\ attempt = TRUE /\ locks = Blocks
    /\ revoked = {} /\ committed = FALSE /\ exposed = FALSE

Submit ==
    /\ client = "prepared" /\ attempt /\ Active
    /\ Send(request) /\ client' = "sent"
    /\ UNCHANGED <<attempt, locks, revoked, committed, exposed>>

Revoke(b) ==
    /\ b \in locks
    /\ locks' = locks \ {b} /\ revoked' = revoked \cup {b}
    /\ UNCHANGED <<env, client, attempt, committed, exposed>>

Commit ==
    LET accept == request.session \in live
                  /\ (attempt \/ Fault = "SkipAttempt")
                  /\ (locks = Blocks \/ Fault = "SkipBlock")
    IN
    /\ Respond(request, IF accept THEN "ok" ELSE "reject")
    /\ committed' = accept
    /\ attempt' = (attempt /\ (~accept \/ Fault = "LeaveAttempt"))
    /\ locks' = IF accept THEN {} ELSE locks
    /\ UNCHANGED <<client, revoked, exposed>>

Ack ==
    /\ client = "sent" /\ Receive(request, "ok") /\ client' = "ack"
    /\ UNCHANGED <<attempt, locks, revoked, committed, exposed>>

Timeout ==
    /\ client = "sent" /\ client' = "resolve"
    /\ UNCHANGED <<env, attempt, locks, revoked, committed, exposed>>

\* Only a successful removal of the attempt is proof of absence.
\* A missing block alone distinguishes neither a commit nor a drop.
Resolve ==
    LET skip == Fault = "AssumeExpired" /\ Session(writer) # request.session IN
    /\ client = "resolve" /\ Active
    /\ client' = IF skip THEN "scan"
                 ELSE IF Fault = "MissingBlock" /\ locks # Blocks THEN "ack"
                 ELSE IF attempt THEN "absent"
                 ELSE IF Fault = "NoScan" THEN "absent" ELSE "scan"
    /\ attempt' = (attempt /\ skip)
    /\ UNCHANGED <<env, locks, revoked, committed, exposed>>

Scan ==
    /\ client = "scan" /\ Active
    /\ client' = IF committed THEN "ack" ELSE "absent"
    /\ UNCHANGED <<env, attempt, locks, revoked, committed, exposed>>

Discard ==
    /\ client = "absent" /\ exposed' = TRUE
    /\ UNCHANGED <<env, client, attempt, locks, revoked, committed>>

LoseSession ==
    LET owner == IF Fault = "CurrentOwner" THEN Session(writer) ELSE request.session IN
    \E s \in live :
        /\ Expire(s)
        /\ IF s = owner \/ Fault = "AnyExpiry"
           THEN /\ locks' = {} /\ attempt' = FALSE
           ELSE UNCHANGED <<locks, attempt>>
        /\ UNCHANGED <<client, revoked, committed, exposed>>

Reconnect ==
    /\ writer \in online /\ Connect(writer)
    /\ UNCHANGED local

Stop ==
    /\ Crash(writer) /\ client' = "down"
    /\ UNCHANGED <<attempt, locks, revoked, committed, exposed>>

Next ==
    \/ Submit \/ Commit \/ Ack \/ Timeout \/ Resolve \/ Scan \/ Discard
    \/ LoseSession \/ Reconnect \/ Stop
    \/ \E b \in Blocks : Revoke(b)
    \/ /\ LoseRequest \/ LoseReply
       /\ UNCHANGED local

I5 == committed => client # "absent" /\ ~exposed
I19 == committed => revoked = {}
AckHasCommit == client = "ack" => committed
FenceLifetime ==
    /\ (attempt \/ locks # {}) => request.session \in live
    /\ (client = "prepared" /\ request.session \in live) => attempt /\ locks = Blocks \ revoked
=============================================================================
