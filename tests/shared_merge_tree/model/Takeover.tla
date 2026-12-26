----------------------------- MODULE Takeover -------------------------------
EXTENDS Naturals

\* Two old tables share one physical key. Each newest durable state
\* initially needs it. In each table the key is retired by an ordinary
\* removal or by dropping the entire table. Both were recovery candidates
\* at the initial LIST. Each PUT or GET below linearizes independently.
CONSTANT Fault
VARIABLES drops, written, allowed, released, claimed, listed, needed, deleting, blob

vars == <<drops, written, allowed, released, claimed, listed, needed, deleting, blob>>
Tables == {"owner", "clone"}

Init ==
    /\ drops \in SUBSET Tables
    /\ written = {} /\ allowed = {} /\ released = {}
    /\ claimed = {} /\ listed = {} /\ needed = {}
    /\ deleting = FALSE /\ blob = TRUE

\* Old side. Publish the removal delta or the dropped marker. A successful
\* claim check authorizes later cleanup, which can stall arbitrarily.
Publish(t) ==
    /\ written' = written \cup {t}
    /\ UNCHANGED <<drops, allowed, released, claimed, listed, needed, deleting, blob>>

CheckClaim(t) ==
    /\ t \in written \/ (t \in drops /\ Fault = "EarlyCheck")
    /\ t \notin claimed \/ Fault = "SkipClaim" \/ (t \in drops /\ Fault = "UncheckedDrop")
    /\ allowed' = allowed \cup {t}
    /\ UNCHANGED <<drops, written, released, claimed, listed, needed, deleting, blob>>

Release(t) ==
    /\ (t \in allowed /\ t \in written) \/ Fault = "SkipDurability"
    /\ released' = released \cup {t}
    /\ UNCHANGED <<drops, written, allowed, claimed, listed, needed, deleting, blob>>

PlanDelete ==
    /\ released = Tables
    /\ deleting' = TRUE
    /\ UNCHANGED <<drops, written, allowed, released, claimed, listed, needed, blob>>

Delete ==
    /\ deleting
    /\ blob' = FALSE
    /\ UNCHANGED <<drops, written, allowed, released, claimed, listed, needed, deleting>>

\* Recovery. Conditional creation has one winner per old incarnation.
Claim(t) ==
    /\ t \notin claimed
    /\ claimed' = claimed \cup {t}
    /\ UNCHANGED <<drops, written, allowed, released, listed, needed, deleting, blob>>

ReadState(t) ==
    /\ t \in claimed \/ Fault = "ListFirst"
    /\ t \notin listed
    /\ listed' = listed \cup {t}
    \* A dropped table has no removal delta. Recovery has to observe the
    \* marker after claiming, even if it already checked at discovery.
    /\ needed' = IF t \notin written \/ (t \in drops /\ Fault = "StaleCandidate")
                 THEN needed \cup {t} ELSE needed
    /\ UNCHANGED <<drops, written, allowed, released, claimed, deleting, blob>>

\* The old clone owns no bytes. After takeover its prefix can be
\* cleaned even while the old owner still sees its outgoing reference.
\* The old clone drop has not yet written its marker and can resume.
RemoveClaim ==
    /\ Fault = "ForgetClaim" /\ drops = Tables
    /\ "clone" \in needed \cap claimed /\ "clone" \notin written
    /\ "owner" \in released
    /\ claimed' = claimed \ {"clone"}
    /\ UNCHANGED <<drops, written, allowed, released, listed, needed, deleting, blob>>

Next ==
    \/ RemoveClaim
    \/ PlanDelete \/ Delete
    \/ \E t \in Tables : Publish(t) \/ CheckClaim(t) \/ Release(t) \/ Claim(t) \/ ReadState(t)

I21 == written # Tables => blob
I24 == needed # {} => blob
=============================================================================
