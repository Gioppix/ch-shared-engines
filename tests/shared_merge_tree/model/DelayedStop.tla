----------------------------- MODULE DelayedStop ---------------------------
EXTENDS Naturals

\* A checker read the original incarnation and generation. Its request
\* to install the permanent marker can arrive after the path is reused,
\* even as an ancestor of a table whose path includes the old marker.
CONSTANT Fault
VARIABLES table, generation, sent, stopped, oldName

Init ==
    /\ table = "A" /\ generation = 1 /\ sent = TRUE
    /\ stopped = FALSE /\ oldName = TRUE

Drop ==
    /\ table = "A" /\ table' = "empty" /\ stopped' = FALSE /\ oldName' = FALSE
    /\ UNCHANGED <<sent, generation>>

Create ==
    /\ table = "empty" /\ table' = "B" /\ generation' = 1
    /\ UNCHANGED <<sent, stopped, oldName>>

\* Nested creates can supply both old paths with the expected version,
\* but a different czxid. A multi compares the version read earlier.
Nested ==
    /\ table = "empty" /\ table' = "directory" /\ oldName' = TRUE
    /\ UNCHANGED <<sent, generation, stopped>>

\* Also test an inconsistent observation as an input to the guard.
\* A healthy closed generation cannot turn itself off.
DifferentGeneration ==
    /\ table = "A" /\ ~stopped /\ generation' = 2
    /\ UNCHANGED <<table, sent, stopped, oldName>>

Report ==
    /\ sent /\ table # "empty" /\ sent' = FALSE
    /\ LET same == CASE Fault = "NoTable" -> TRUE
                     [] Fault = "NameOnly" -> oldName
                     [] OTHER -> table = "A"
       IN stopped' = same /\ (generation = 1 \/ Fault = "NoGeneration")
    /\ UNCHANGED <<table, generation, oldName>>

Next == Drop \/ Create \/ Nested \/ DifferentGeneration \/ Report
RightTable == stopped => table = "A" /\ generation = 1
=============================================================================
