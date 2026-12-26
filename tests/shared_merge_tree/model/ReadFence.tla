----------------------------- MODULE ReadFence -----------------------------
EXTENDS Naturals

\* A follower starts before two ordered commits. Trimming entry 1 leaves
\* entry 2 as the head. A query may start before or after either commit.
CONSTANT Fault
VARIABLES head, open, known, trimmed, applied, query, required, invalid

Init ==
    /\ head = 0 /\ open = TRUE /\ known = FALSE /\ trimmed = FALSE
    /\ applied = 0 /\ query = "idle" /\ required = 0 /\ invalid = FALSE

Commit ==
    /\ head < 2 /\ head' = head+1
    /\ UNCHANGED <<open, known, trimmed, applied, query, required, invalid>>

Close ==
    /\ open /\ open' = FALSE
    /\ UNCHANGED <<head, known, trimmed, applied, query, required, invalid>>

Notify ==
    /\ ~open /\ known' = TRUE
    /\ UNCHANGED <<head, open, trimmed, applied, query, required, invalid>>

Trim ==
    /\ head = 2 /\ ~open
    /\ trimmed' = TRUE
    /\ UNCHANGED <<head, open, known, applied, query, required, invalid>>

Start ==
    /\ query = "idle"
    /\ query' = "sync" /\ required' = head
    /\ UNCHANGED <<head, open, known, trimmed, applied, invalid>>

Sync ==
    /\ query = "sync"
    \* Only the broken variant tests the epoch separately at this step.
    /\ Fault # "SplitCheck" \/ open
    /\ query' = "reading"
    /\ UNCHANGED <<head, open, known, trimmed, applied, required, invalid>>

\* Model a read from a follower at any position that satisfies this
\* session's lower bound. The epoch and next entry are read together.
Read ==
    /\ query = "reading" /\ ~known
    /\ open \/ (Fault = "SplitCheck" /\ trimmed)
    /\ \E prefix \in applied..head :
        /\ prefix >= required \/ Fault = "NoSync"
        /\ IF prefix > applied /\ ~(trimmed /\ applied = 0)
           THEN /\ applied' = applied+1
                /\ UNCHANGED <<query, invalid>>
           ELSE /\ query' = "returned"
                /\ invalid' = (~open \/ applied < required)
                /\ UNCHANGED applied
    /\ UNCHANGED <<head, open, known, trimmed, required>>

Ordinary ==
    /\ known /\ Fault = "ServeClosed"
    /\ invalid' = TRUE
    /\ UNCHANGED <<head, open, known, trimmed, applied, query, required>>

Next == Commit \/ Close \/ Notify \/ Trim \/ Start \/ Sync \/ Read \/ Ordinary
I29 == ~invalid
=============================================================================
