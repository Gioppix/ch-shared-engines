----------------------------- MODULE Environment -----------------------------
EXTENDS Integers

CONSTANTS Nodes, MaxSession, MaxTime, Skew
ASSUME /\ Nodes # {}
       /\ MaxSession \in Nat \ {0}
       /\ MaxTime \in Nat
       /\ Skew \in Nat

VARIABLES online, epoch, firstSession, live, requests, replies, now

connections == <<online, epoch, firstSession, live>>
network == <<requests, replies>>
env == <<connections, network, now>>

Session(n) == <<n, epoch[n]>>
\* Each observation can use a different local wall clock, including after a jump.
ClockReadings == (now - Skew)..(now + Skew)

EnvInit ==
    /\ online = Nodes
    /\ epoch = [n \in Nodes |-> 1]
    /\ firstSession = epoch
    /\ live = {<<n, 1>> : n \in Nodes}
    /\ requests = {}
    /\ replies = {}
    /\ now = 0

EnvTypeOK ==
    /\ online \subseteq Nodes
    /\ epoch \in [Nodes -> 1..MaxSession]
    /\ \A n \in Nodes : firstSession[n] \in 1..epoch[n]
    /\ live \subseteq Nodes \X (1..MaxSession)
    /\ now \in 0..MaxTime

\* A process stops without notifying Keeper or cancelling packets.
\* The calling model clears volatile application state in the same step.
Crash(n) ==
    /\ n \in online
    /\ online' = online \ {n}
    /\ UNCHANGED <<epoch, firstSession, live, network, now>>

\* Opening a new session need not wait for the old one to expire.
Connect(n) ==
    /\ epoch[n] < MaxSession
    /\ online' = online \cup {n}
    /\ epoch' = [epoch EXCEPT ![n] = @ + 1]
    /\ firstSession' = IF n \in online THEN firstSession
                       ELSE [firstSession EXCEPT ![n] = epoch[n] + 1]
    /\ live' = live \cup {<<n, epoch[n] + 1>>}
    /\ UNCHANGED <<network, now>>

\* Expiry removes ephemeral ownership. The client can still be running.
Expire(s) ==
    /\ s \in live
    /\ live' = live \ {s}
    /\ UNCHANGED <<online, epoch, firstSession, network, now>>

\* A request is an immutable record with a session field and an identity
\* unique per transmission. The caller supplies the payload and retry IDs.
\* The worker belongs to a process, which can span several Keeper sessions.
\* The protocol decides whether an old session's operation is still valid.
SameProcess(r) ==
    /\ r.session[1] \in online
    /\ r.session[2] \in firstSession[r.session[1]]..epoch[r.session[1]]

Send(r) ==
    /\ SameProcess(r)
    /\ requests' = requests \cup {r}
    /\ UNCHANGED <<connections, replies, now>>

\* Compose with the service's atomic state change or rejection. Delivery
\* itself checks no session. S3 has no knowledge of Keeper ownership.
Respond(r, result) ==
    /\ r \in requests
    /\ requests' = requests \ {r}
    /\ replies' = replies \cup {<<r, result>>}
    /\ UNCHANGED <<connections, now>>

Receive(r, result) ==
    /\ <<r, result>> \in replies
    /\ SameProcess(r)
    /\ replies' = replies \ {<<r, result>>}
    /\ UNCHANGED <<connections, requests, now>>

LoseRequest ==
    \E r \in requests :
        /\ requests' = requests \ {r}
        /\ UNCHANGED <<connections, replies, now>>

LoseReply ==
    \E reply \in replies :
        /\ replies' = replies \ {reply}
        /\ UNCHANGED <<connections, requests, now>>

Tick ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<connections, network>>
=============================================================================
