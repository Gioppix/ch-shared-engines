---------------------------- MODULE ValidateChain --------------------------
EXTENDS Naturals

\* Keeper never loses an entry. Zero is the activated start. A writer
\* can publish a delta ending at 2 or 3. After folding at 2 and deleting
\* the first delta, a delayed PUT of the shorter delta 0 -> 1 can land.
CONSTANT Fault
VARIABLES head, k, first, second, base, trimmed, phase, initial, seen, floor, p

history == <<head, k, first, second, base, trimmed>>
reader == <<phase, initial, seen, floor, p>>
vars == <<history, reader>>

Init ==
    /\ head = 0 /\ k = 0 /\ first = 0 /\ second = 0 /\ base = 0 /\ trimmed = FALSE
    /\ phase = "begin" /\ initial = 0 /\ seen = 0 /\ floor = 0 /\ p = 0

Append ==
    /\ head < 3 /\ head' = head + 1
    /\ UNCHANGED <<k, first, second, base, trimmed, reader>>

Put ==
    /\ k = 0 /\ first = 0 /\ head >= 2
    /\ first' \in 2..head
    /\ UNCHANGED <<head, k, second, base, trimmed, reader>>

Extend ==
    /\ k = 2 /\ second = 0 /\ head = 3
    /\ second' = 3
    /\ UNCHANGED <<head, k, first, base, trimmed, reader>>

Confirm ==
    /\ IF k = 0 THEN first >= 2 ELSE k = 2 /\ second = 3
    /\ k' = IF k = 0 THEN first ELSE second
    /\ UNCHANGED <<head, first, second, base, trimmed, reader>>

Fold ==
    /\ first = 2 /\ base = 0 /\ (k >= 2 \/ Fault = "EarlyFold")
    /\ base' = 2
    /\ UNCHANGED <<head, k, first, second, trimmed, reader>>

Trim ==
    /\ base = 2 /\ ~trimmed
    /\ first' = 0 /\ trimmed' = TRUE
    /\ UNCHANGED <<head, k, second, base, reader>>

Delayed ==
    /\ trimmed /\ first = 0 /\ first' = 1
    /\ UNCHANGED <<head, k, second, base, trimmed, reader>>

\* Each change of K raises its version. The first read remembers that
\* version and a prefix of the committed log available to this session.
Begin ==
    /\ phase = "begin" /\ phase' = "list"
    /\ initial' = k /\ seen' = head
    /\ UNCHANGED <<history, floor, p>>

List ==
    /\ phase = "list" /\ phase' = "first" /\ floor' = base
    /\ UNCHANGED <<history, initial, seen, p>>

ReadFirst ==
    /\ phase = "first"
    /\ p' = IF floor = 0 THEN first ELSE floor
    /\ phase' = IF p' = 0 /\ initial > 0 THEN "begin" ELSE "second"
    /\ UNCHANGED <<history, initial, seen, floor>>

ReadSecond ==
    /\ phase = "second" /\ phase' = "list again"
    /\ p' = IF p = 2 /\ second = 3 THEN second ELSE p
    /\ UNCHANGED <<history, initial, seen, floor>>

Relist ==
    /\ phase = "list again"
    /\ phase' = IF floor # base /\ Fault # "NoRelist" THEN "begin" ELSE "verify"
    /\ UNCHANGED <<history, initial, seen, floor, p>>

\* The final multi-read follows a sync. A read before the chain was
\* observed can miss a newly committed suffix. A different K during
\* validation invalidates both the log comparison and the sampled end.
Verify ==
    /\ phase = "verify"
    /\ LET stale == Fault = "SyncFirst"
           current == IF stale THEN initial ELSE k
           logEnd == IF stale THEN seen ELSE head
       IN phase' = IF current # initial /\ Fault # "SkipVersion" THEN "begin"
                   ELSE IF floor <= current /\ current <= p /\ p <= logEnd
                   THEN "ready" ELSE "stopped"
    /\ UNCHANGED <<history, initial, seen, floor, p>>

Writer == Append \/ Put \/ Extend \/ Confirm \/ Fold \/ Trim \/ Delayed
Validate == Begin \/ List \/ ReadFirst \/ ReadSecond \/ Relist \/ Verify
Next == Writer \/ Validate
Spec == Init /\ [][Next]_vars /\ WF_vars(Validate)
End ==
    LET pos == IF base = 2 THEN base ELSE first
    IN IF pos = 2 /\ second = 3 THEN 3 ELSE pos
I22 == k <= End
Healthy == phase # "stopped"
Accepted == <>(phase = "ready")
=============================================================================
