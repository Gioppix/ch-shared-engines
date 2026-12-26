----------------------------- MODULE TakeName ------------------------------
EXTENDS Naturals, FiniteSets

\* Two servers claim the same name after its old epoch has closed.
\* A registration can also disappear and be recreated at version zero.
CONSTANT Fault
Servers == {"s1", "s2"}
VARIABLES owner, czxid, version, read, opened

Init ==
    /\ owner = "old" /\ czxid = 1 /\ version = 0
    /\ read = {} /\ opened = {}

Inspect(s) ==
    /\ owner = "old"
    /\ read' = read \cup {s}
    /\ UNCHANGED <<owner, czxid, version, opened>>

Remove ==
    /\ owner = "old" /\ owner' = "absent"
    /\ UNCHANGED <<czxid, version, read, opened>>

\* Each server read czxid 1, version 0. A new owner stays active,
\* so a fresh read of a competing registration would reject takeover.
Take(s) ==
    /\ s \in read \ opened /\ owner # "absent"
    /\ version = 0 \/ Fault = "SkipVersion"
    /\ czxid = 1 \/ Fault = "SkipCreation"
    /\ version' = version + 1 /\ owner' = s /\ opened' = opened \cup {s}
    /\ UNCHANGED <<czxid, read>>

Create(s) ==
    /\ owner = "absent"
    /\ owner' = s /\ czxid' = 2 /\ version' = 0 /\ opened' = {s}
    /\ UNCHANGED read

Next == Remove \/ (\E s \in Servers : Inspect(s) \/ Take(s) \/ Create(s))
OneOwner == opened = ({owner} \cap Servers) /\ Cardinality(opened) <= 1
=============================================================================
