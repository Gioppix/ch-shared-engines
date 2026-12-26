----------------------------- MODULE AttachName ----------------------------
EXTENDS Naturals

\* A local table restarts. Its earlier epoch has closed. An administrator
\* can remove the registration and CREATE can take the name from there.
CONSTANT Fault
Ours == [server |-> 1, uuid |-> 1]
Others == {[server |-> 2, uuid |-> 1], [server |-> 1, uuid |-> 2]}
Absent == [server |-> 0, uuid |-> 0]
VARIABLES member, observed, phase

Init ==
    /\ member = Ours /\ observed = Absent /\ phase = "restart"

Remove ==
    /\ phase # "joined" /\ member = Ours /\ member' = Absent
    /\ UNCHANGED <<observed, phase>>

Create ==
    /\ phase # "joined" /\ member = Absent /\ member' \in Others
    /\ UNCHANGED <<observed, phase>>

Read ==
    /\ phase = "restart" /\ observed' = member /\ phase' = "ready"
    /\ UNCHANGED member

Attach ==
    /\ phase = "ready"
    /\ IF observed = Absent
       THEN Fault = "Recreate"
       ELSE /\ observed.uuid = Ours.uuid \/ Fault = "ServerAlone"
            /\ observed.server = Ours.server \/ Fault = "UUIDAlone"
    /\ observed = member \/ Fault = "NoRecheck"
    /\ phase' = "joined"
    /\ UNCHANGED <<member, observed>>

Next == Read \/ Attach \/ Remove \/ Create
OwnName == phase = "joined" => member = Ours
=============================================================================
