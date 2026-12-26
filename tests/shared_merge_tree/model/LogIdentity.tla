----------------------------- MODULE LogIdentity ---------------------------
EXTENDS Naturals, Sequences

\* A replica remembers entry identities at its applied and acknowledged
\* positions. Restore a shorter history, then reuse the sequence numbers.
CONSTANT Fault
VARIABLES history, applied, ack, stage, passed
Original == <<"a", "b", "c">>
Replacements == <<"w", "x", "y", "z">>

Init ==
    /\ history = Original
    /\ applied \in 1..3 /\ ack \in 1..3
    /\ stage = "connected" /\ passed = FALSE

Restore ==
    /\ stage = "connected"
    /\ \E n \in 0..3 : history' = SubSeq(history, 1, n)
    /\ stage' = "reconnect"
    /\ UNCHANGED <<applied, ack, passed>>

Regrow ==
    /\ stage = "reconnect" /\ Len(history) < 4
    /\ history' = Append(history, Replacements[Len(history)+1])
    /\ UNCHANGED <<stage, applied, ack, passed>>

Matches(i) ==
    /\ Len(history) >= i
    /\ Fault = "NumbersOnly" \/ history[i] = Original[i]

Check ==
    /\ stage = "reconnect"
    /\ passed' = ((Fault = "IgnoreApplied" \/ Matches(applied))
                  /\ (Fault = "IgnoreAck" \/ Matches(ack)))
    /\ stage' = "checked"
    /\ UNCHANGED <<history, applied, ack>>

Next == Restore \/ Regrow \/ Check

\* Every remembered prefix must be intact before allowing cleanup.
I30 == passed => \A i \in (1..applied \cup 1..ack) :
                     i <= Len(history) /\ history[i] = Original[i]
=============================================================================
