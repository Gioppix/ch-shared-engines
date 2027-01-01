---------------------------- MODULE CleaningSet ----------------------------
EXTENDS Naturals

\* Two cleaners can overlap when a lease is lost. Both use the old
\* incarnation. Each one cleans several records in one batch. Record
\* entry is drained, it has removed uid 2 and maybe uid 1, and only 2
\* has a reference. Record three is a retired uid without one. Record
\* two exists after uid 2 has moved from the entry to retired.
CONSTANT Fault
Workers == {1, 2}
Names == {"entry", "two", "three"}
VARIABLES inputs, entry, retired, cleaning, version, reused, referenced, started, gone, work

UidsOf(record) == CASE record = "entry" -> inputs [] record = "two" -> {2} [] record = "three" -> {3}
Uids(batch) == UNION {UidsOf(record) : record \in batch}
Exists(record) == IF record = "entry" THEN entry ELSE UidsOf(record) \subseteq retired

Init ==
    /\ inputs \in {{1, 2}, {2}}
    /\ entry = TRUE /\ retired = {3} /\ referenced = TRUE
    /\ cleaning = {} /\ version = 0 /\ reused = FALSE
    /\ started = {} /\ gone = {}
    /\ work = [i \in Workers |-> [phase |-> "pick", batch |-> {}, mine |-> {},
                                 seen |-> 0, saved |-> {}, retried |-> FALSE]]

Release ==
    /\ referenced /\ referenced' = FALSE
    /\ UNCHANGED <<inputs, entry, retired, cleaning, version, reused, started, gone, work>>

\* A new table at this path has another entry. Its cleaning list is
\* empty, either initially or after cleaning an unrelated entry.
Reuse ==
    /\ ~reused /\ reused' = TRUE
    /\ entry' = TRUE /\ retired' = {} /\ cleaning' = {} /\ version' \in {0, 2}
    /\ UNCHANGED <<inputs, referenced, started, gone, work>>

\* A retired uid is only picked without a reference. That is final.
Pick(i) ==
    /\ ~reused /\ work[i].phase = "pick"
    /\ \E batch \in (SUBSET Names) \ {{}} :
        /\ \A record \in batch : Exists(record)
        /\ "two" \in batch => ~referenced
        /\ work' = [work EXCEPT ![i].batch = batch, ![i].phase = "read"]
    /\ UNCHANGED <<inputs, entry, retired, cleaning, version, reused, referenced, started, gone>>

\* One moment: the list, the references, and which records are still
\* there. The others are finished and leave the batch. After a lost
\* comparison, everything is decided again once.
Read(i) ==
    LET w == work[i]
        batch == IF Fault \in {"NoRecord", "OneRecord"} THEN w.batch ELSE {record \in w.batch : Exists(record)}
        retry == w.phase \in {"publish", "delete"}
                 /\ (w.seen # version \/ \E record \in w.batch : ~Exists(record))
        mine == IF referenced /\ Fault # "IgnoreReference" THEN Uids(batch) \ {2} ELSE Uids(batch)
    IN /\ ~reused /\ batch # {}
       /\ w.phase = "read" \/ (retry /\ ~w.retried)
       /\ work' = [work EXCEPT ![i].phase = "publish", ![i].batch = batch, ![i].mine = mine,
                               ![i].saved = cleaning, ![i].seen = version, ![i].retried = retry]
       /\ UNCHANGED <<inputs, entry, retired, cleaning, version, reused, referenced, started, gone>>

Publish(i) ==
    LET w == work[i]
    IN /\ w.phase = "publish" /\ ~(w.mine \subseteq w.saved)
       /\ ~reused \/ Fault = "NoPublishMarker"
       /\ \/ \A record \in w.batch : Exists(record)
          \/ Fault = "NoRecord"
          \/ Fault = "OneRecord" /\ \E record \in w.batch : Exists(record)
       /\ version = w.seen \/ Fault = "NoPublishVersion"
       /\ cleaning' = IF Fault = "Overwrite" THEN w.mine ELSE w.saved \cup w.mine
       /\ version' = version + 1
       /\ work' = [work EXCEPT ![i].phase = "delete", ![i].seen = version', ![i].saved = cleaning']
       /\ UNCHANGED <<inputs, entry, retired, reused, referenced, started, gone>>

\* If all uids are in the list already, or none has to go there, nothing
\* is written, and nothing is checked before the deletion.
Skip(i) ==
    LET w == work[i]
    IN /\ w.phase = "publish" /\ w.mine \subseteq w.saved
       /\ work' = [work EXCEPT ![i].phase = "delete"]
       /\ UNCHANGED <<inputs, entry, retired, cleaning, version, reused, referenced, started, gone>>

\* Each uid has two objects. The manifest goes last. The object storage
\* can refuse each of them, so some uids of a batch can stay for ever. A
\* retry of a successful delete can confirm absence without changing state.
Delete(i) ==
    /\ work[i].phase = "delete" \/ (Fault = "EarlyDelete" /\ work[i].phase = "publish")
    /\ \E uid \in work[i].mine \ gone :
        /\ started' = started \cup {uid}
        /\ gone' = IF uid \in started THEN gone \cup {uid} ELSE gone
    /\ UNCHANGED <<inputs, entry, retired, cleaning, version, reused, referenced, work>>

\* Only the records whose uids are all gone or referenced. The others
\* stay in the log or in retired, and their uids in the list. If no uid
\* of the finished ones is in the list, the list is not touched.
Finish(i) ==
    LET w == work[i]
        confirmed == IF Fault = "EarlyFinish" THEN started ELSE gone
        complete == {record \in w.batch : (UidsOf(record) \cap w.mine) \subseteq confirmed}
        done == IF Fault = "FinishAll" /\ complete # {} THEN w.batch ELSE complete
        cleaned == IF Fault = "ForgetRefused" THEN w.mine ELSE Uids(done) \cap w.mine
    IN /\ w.phase = "delete" /\ done # {}
       /\ ~reused \/ Fault = "NoFinishMarker"
       /\ \A record \in done : Exists(record)
       /\ version = w.seen \/ cleaned = {} \/ Fault = "NoFinishVersion"
       /\ entry' = (entry /\ "entry" \notin done)
       /\ retired' = (retired \ Uids(done)) \cup (IF Fault = "NoRetire" THEN {} ELSE Uids(done) \ w.mine)
       /\ cleaning' = IF cleaned = {} THEN cleaning ELSE w.saved \ cleaned
       /\ version' = IF cleaned = {} THEN version ELSE version + 1
       /\ work' = [work EXCEPT ![i].phase = "done"]
       /\ UNCHANGED <<inputs, referenced, started, gone, reused>>

Next == Release \/ Reuse \/ \E i \in Workers : Pick(i) \/ Read(i) \/ Publish(i) \/ Skip(i) \/ Delete(i) \/ Finish(i)

Records == IF reused THEN {} ELSE retired \cup (IF entry THEN inputs ELSE {})
Listed == (started \intersect Records) \subseteq cleaning
Backed == cleaning \subseteq Records
Kept == referenced => 2 \notin (cleaning \cup started)
Tracked == reused \/ (inputs \cup {3}) \subseteq (Records \cup gone)
NewTable == reused => entry
NoRetireWitness == Fault # "RetireProbe" \/ ~(~reused /\ ~entry /\ 2 \in gone /\ 2 \notin retired /\ cleaning = {}
                                             /\ \E i \in Workers : "two" \in work[i].batch)
NoRetryWitness == Fault # "RetryProbe" \/ ~(\E i \in Workers : work[i].retried /\ work[i].phase = "done")
\* One cleaner has finished only one record of its batch, and the other cleaner the rest.
NoPartWitness == Fault # "PartProbe" \/ ~(work[1].batch = {"entry", "three"} /\ work[2].batch = {"entry"}
                                         /\ \A i \in Workers : work[i].phase = "done")
=============================================================================
