---------------------------- MODULE CleaningSet ----------------------------
EXTENDS Naturals

\* Two cleaners can overlap when a lease is lost. Both use the old
\* incarnation. Entry N is drained, followed by an empty head. Only
\* uid 2 has a reference. A separate retired uid 3 is ready too.
CONSTANT Fault
Workers == {1, 2}
Inputs == {1, 2}
VARIABLES entry, retired, cleaning, version, reused, referenced, started, gone, work

Init ==
    /\ entry = TRUE /\ retired = {3} /\ referenced = TRUE
    /\ cleaning = {} /\ version = 0 /\ reused = FALSE
    /\ started = {} /\ gone = {}
    /\ work = [i \in Workers |-> [phase |-> "pick", job |-> {}, mine |-> {},
                                 seen |-> 0, saved |-> {}, retried |-> FALSE]]

Release ==
    /\ referenced /\ referenced' = FALSE
    /\ UNCHANGED <<entry, retired, cleaning, version, reused, started, gone, work>>

\* A new table at this path has another N. Its cleaning list is
\* empty, either initially or after cleaning an unrelated entry.
Reuse ==
    /\ ~reused /\ reused' = TRUE
    /\ entry' = TRUE /\ retired' = {} /\ cleaning' = {} /\ version' \in {0, 2}
    /\ UNCHANGED <<referenced, started, gone, work>>

Exists(job) == IF job = Inputs THEN entry ELSE job \subseteq retired

Pick(i) ==
    /\ ~reused /\ work[i].phase = "pick"
    /\ \E job \in {Inputs, {2}, {3}} :
        /\ Exists(job)
        \* Isolate the division of N before and after the last reference vanishes.
        /\ Fault # "NoFinishVersion" \/ job = Inputs
        /\ work' = [work EXCEPT ![i].job = job, ![i].phase = "read"]
    /\ UNCHANGED <<entry, retired, cleaning, version, reused, referenced, started, gone>>

\* Observe the list and divide the work. A lost comparison can
\* trigger one fresh read, including a new decision about uid 2.
Read(i) ==
    LET w == work[i]
        retry == w.phase \in {"publish", "delete"} /\ w.seen # version
        mine == IF referenced /\ Fault # "IgnoreReference" THEN w.job \ {2} ELSE w.job
    IN /\ ~reused /\ mine # {}
       /\ w.phase = "read" \/ (retry /\ ~w.retried)
       /\ work' = [work EXCEPT ![i].phase = "publish", ![i].mine = mine,
                               ![i].saved = cleaning, ![i].seen = version, ![i].retried = retry]
       /\ UNCHANGED <<entry, retired, cleaning, version, reused, referenced, started, gone>>

Publish(i) ==
    LET w == work[i]
    IN /\ w.phase = "publish"
       /\ ~reused \/ Fault = "NoPublishMarker"
       /\ Exists(w.job) \/ Fault = "NoRecord"
       /\ version = w.seen \/ Fault = "NoPublishVersion"
       /\ cleaning' = IF Fault = "Overwrite" THEN w.mine ELSE w.saved \cup w.mine
       /\ version' = version + 1
       /\ work' = [work EXCEPT ![i].phase = "delete", ![i].seen = version', ![i].saved = cleaning']
       /\ UNCHANGED <<entry, retired, reused, referenced, started, gone>>

\* Each uid has two objects. The manifest goes last. A retry of
\* a successful delete can confirm absence without changing state.
Delete(i) ==
    /\ work[i].phase = "delete" \/ (Fault = "EarlyDelete" /\ work[i].phase = "publish")
    /\ \E uid \in work[i].mine \ gone :
        /\ started' = started \cup {uid}
        /\ gone' = IF uid \in started THEN gone \cup {uid} ELSE gone
    /\ UNCHANGED <<entry, retired, cleaning, version, reused, referenced, work>>

Finish(i) ==
    LET w == work[i]
    IN /\ w.phase = "delete"
       /\ w.mine \subseteq (IF Fault = "EarlyFinish" THEN started ELSE gone)
       /\ ~reused \/ Fault = "NoFinishMarker"
       /\ Exists(w.job)
       /\ version = w.seen \/ (Fault = "NoFinishVersion" /\ w.mine = {1} /\ 2 \in cleaning)
       /\ entry' = (entry /\ w.job # Inputs)
       /\ retired' = (retired \ w.job) \cup (IF Fault = "NoRetire" THEN {} ELSE w.job \ w.mine)
       /\ cleaning' = w.saved \ w.mine
       /\ version' = version + 1
       /\ work' = [work EXCEPT ![i].phase = "done"]
       /\ UNCHANGED <<referenced, started, gone, reused>>

Next == Release \/ Reuse \/ \E i \in Workers : Pick(i) \/ Read(i) \/ Publish(i) \/ Delete(i) \/ Finish(i)

Records == IF reused THEN {} ELSE retired \cup (IF entry THEN Inputs ELSE {})
Listed == (started \intersect Records) \subseteq cleaning
Backed == cleaning \subseteq Records
Kept == referenced => 2 \notin (cleaning \cup started)
Tracked == reused \/ (Inputs \cup {3}) \subseteq (Records \cup gone)
NewTable == reused => entry
NoRetireWitness == Fault # "RetireProbe" \/ ~(~reused /\ ~entry /\ 2 \in gone /\ 2 \notin retired /\ cleaning = {}
                                             /\ \E i \in Workers : work[i].job = {2})
NoRetryWitness == Fault # "RetryProbe" \/ ~(\E i \in Workers : work[i].retried /\ work[i].phase = "done")
=============================================================================
