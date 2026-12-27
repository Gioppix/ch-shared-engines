----------------------------- MODULE Replaced ------------------------------
EXTENDS Naturals, Sequences

\* A observes the permanent fence in object storage. B has not
\* received a watch yet. Its own commit may already be in flight.
\* C restarts after the marker exists. It joins, so that queries work,
\* and closes its earlier epoch.
\*
\* This Keeper may have come back without the last acknowledged insert of
\* that epoch, which no delta contains. Then nobody here notices the loss,
\* and the insert is found only by its objects. Recovery does not offer the
\* objects of an epoch that is closed in the state it has read.
CONSTANT Fault
VARIABLES closed, observed, marker, sent, committed, dropped,
          log,       \* Entry 1 removes a part that C's earlier epoch can still use.
          joined, open,
          chain,     \* The deltas contain the first entries, up to this one.
          position,  \* T/recovery
          writer, from, to,
          state,     \* What the last recovery has read of the chain, or none.
          cleaner, blob

core == <<closed, observed, marker, sent, committed, dropped>>
delta == <<chain, position, writer, from, to>>
clean == <<cleaner, blob>>
vars == <<core, log, joined, open, delta, state, clean>>

None == 100
Entry(kind) == [kind |-> kind, late |-> marker]

Init ==
    /\ closed = FALSE /\ observed = FALSE /\ marker = FALSE
    /\ sent = FALSE /\ committed = FALSE /\ dropped = FALSE
    /\ log = <<[kind |-> "remove", late |-> FALSE]>>
    /\ joined = FALSE /\ open = TRUE
    /\ chain = 0 /\ position = 0 /\ writer = "idle" /\ from = 0 /\ to = 0
    /\ state = None /\ cleaner = "idle" /\ blob = TRUE

Close ==
    /\ closed' = TRUE
    /\ UNCHANGED <<observed, marker, sent, committed, dropped, log, joined, open, delta, state, clean>>

\* It can be repeated, also much later, as long as no attempt has won.
Recover ==
    /\ closed /\ state' = chain
    /\ UNCHANGED <<core, log, joined, open, delta, clean>>

Observe ==
    /\ closed /\ observed' = TRUE
    /\ UNCHANGED <<closed, marker, sent, committed, dropped, log, joined, open, delta, state, clean>>

Report ==
    /\ observed /\ ~dropped /\ marker' = TRUE
    /\ UNCHANGED <<closed, observed, sent, committed, dropped, log, joined, open, delta, state, clean>>

Send ==
    /\ ~dropped /\ ~committed /\ ~sent
    /\ ~marker \/ Fault = "OnlyObserver"
    /\ sent' = TRUE
    /\ UNCHANGED <<closed, observed, marker, committed, dropped, log, joined, open, delta, state, clean>>

Commit ==
    /\ sent /\ ~dropped
    /\ ~marker \/ Fault \in {"OnlyObserver", "BeforeSend"}
    /\ committed' = TRUE /\ sent' = FALSE
    /\ log' = Append(log, Entry("insert"))
    /\ UNCHANGED <<closed, observed, marker, dropped, joined, open, delta, state, clean>>

\* Without the marker, a join is a commit like any other and needs a look.
Join ==
    /\ marker /\ ~dropped /\ ~joined
    /\ joined' = TRUE /\ log' = Append(log, Entry("join"))
    /\ UNCHANGED <<core, open, delta, state, clean>>

CloseOwn ==
    /\ joined /\ ~dropped /\ open
    /\ open' = FALSE /\ log' = Append(log, Entry("close"))
    /\ UNCHANGED <<core, joined, delta, state, clean>>

JoinedInsert ==
    /\ Fault = "JoinedInsert" /\ joined /\ ~dropped /\ ~committed
    /\ committed' = TRUE /\ log' = Append(log, Entry("insert"))
    /\ UNCHANGED <<closed, observed, marker, sent, dropped, joined, open, delta, state, clean>>

\* One multi-read shows the entries and the marker.
ReadLog ==
    /\ writer = "idle" /\ ~dropped
    /\ ~marker \/ Fault = "DeltaAfter"
    /\ Len(log) > position
    /\ writer' = "put" /\ from' = position /\ to' = Len(log)
    /\ UNCHANGED <<core, log, joined, open, chain, position, state, clean>>

\* The request can arrive much later. An existing delta stays as it is.
Put ==
    /\ writer = "put" /\ writer' = "look"
    /\ chain' = IF chain > from THEN chain ELSE to
    /\ UNCHANGED <<core, log, joined, open, position, from, to, state, clean>>

Look ==
    /\ writer = "look"
    /\ writer' = IF closed THEN "idle" ELSE "set"
    /\ observed' = (observed \/ closed)
    /\ UNCHANGED <<closed, marker, sent, committed, dropped, log, joined, open, chain, position, from, to, state, clean>>

SetPosition ==
    /\ writer = "set" /\ writer' = "idle"
    /\ position' = IF position = from /\ ~dropped THEN chain ELSE position
    /\ UNCHANGED <<core, log, joined, open, chain, from, to, state, clean>>

\* All other replicas have applied entry 1.
MayDelete ==
    /\ ~open
    /\ position >= 1 \/ Fault \in {"NoPosition", "NoGuards"}
    /\ ~closed \/ Fault \in {"NoRight", "NoGuards"}

Clean ==
    /\ cleaner = "idle" /\ ~dropped /\ MayDelete /\ cleaner' = "delete"
    /\ UNCHANGED <<core, log, joined, open, delta, state, blob>>

Delete ==
    /\ cleaner = "delete" /\ blob' = FALSE /\ cleaner' = "done"
    /\ UNCHANGED <<core, log, joined, open, delta, state>>

Drop ==
    /\ dropped' = TRUE
    /\ UNCHANGED <<closed, observed, marker, sent, committed, log, joined, open, delta, state, clean>>

Next ==
    \/ Close \/ Recover \/ Observe \/ Report \/ Send \/ Commit \/ Drop
    \/ Join \/ CloseOwn \/ JoinedInsert
    \/ ReadLog \/ Put \/ Look \/ SetPosition \/ Clean \/ Delete

I34 == \A i \in 1..Len(log) : log[i].late => log[i].kind \in {"join", "close"}

\* The acknowledged insert that Keeper has forgotten is offered.
I27 == state /= None => \A i \in 1..state : log[i].kind /= "close"

\* A state without the removal still names the objects of the part.
I21 == state = 0 => blob

NoJoinWitness == Fault = "JoinProbe" => ~(~open /\ state >= 1 /\ state /= None /\ position >= 1)
=============================================================================
