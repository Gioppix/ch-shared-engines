------------------------------ MODULE OldKeeper ----------------------------
EXTENDS Naturals, Sequences, FiniteSets

\* Keeper can start with an older copy of its data. Everything that it has
\* confirmed since then is gone, and nothing in Keeper itself shows that.
\* The log is the sequence of all that Keeper has confirmed, so an older
\* copy is a prefix of it, or of what Keeper had before an earlier restore:
\* first somebody starts the wrong copy, and then the right one. Ids are
\* random, so none is used twice.
\*
\* A mark is announced in Keeper and then written once to the object storage.
\* The next one needs the previous one there. Whoever deletes lists the marks
\* and then reads Keeper: it has to know the newest mark, and this one has to
\* be from its own session. An older one proves nothing, because a copy that is
\* newer than this Keeper can have its mark still on its way. If Keeper has gone
\* on by more than one mark in between, that proves nothing, and one looks
\* again.
\*
\* "join" is a fact on which another DROP TABLE depends. The object storage
\* gets it with a delta, and CREATE TABLE waits for that. "claim" stands for
\* any other fact in Keeper because of which objects must stay, and which
\* nobody has thought of. Only the marks protect it.
\*
\* "insert" is an insert whose reply was lost. Keeper has accepted or refused
\* it. Another server can have sent a delta with it that is still on its way.
\*
\* One run has only one of the three, because no action needs two of them.
CONSTANTS Fault, Fact
MaxMarks == IF Fact = "claim" THEN 3 ELSE 1
MaxRestores == 2
VARIABLES log, next, puts, marks, deltas, chain, waiting, acked, gone,
          look, proof, alarm, claimed, kept, deleted, unclaimed, restores,
          insert, same, cut, saved, first
vars == <<log, next, puts, marks, deltas, chain, waiting, acked, gone,
          look, proof, alarm, claimed, kept, deleted, unclaimed, restores,
          insert, same, cut, saved, first>>
Rest == <<insert, same, cut, saved, first>>

Event(t, who, id) == [t |-> t, who |-> who, id |-> id]
Ids(l) == {l[i].id : i \in DOMAIN l}
IsMember(l, s) ==
    \E i \in DOMAIN l :
        /\ l[i].t = "join" /\ l[i].who = s
        /\ \A j \in DOMAIN l : j > i => ~(l[j].t = "leave" /\ l[j].who = s)
Members(l) == {s \in {"A", "B"} : IsMember(l, s)}
Marks(l) == SelectSeq(l, LAMBDA e : e.t = "mark")
Count(l) == Len(Marks(l))
\* Keeper keeps only the last two of them.
Known(l) == {<<n, Marks(l)[n].id>> : n \in {m \in 1..Count(l) : m + 1 >= Count(l)}}
None == <<0, 0>>
Newest(set) == IF set = {} THEN None ELSE CHOOSE m \in set : \A o \in set : o[1] <= m[1]
NoLook == [step |-> "none", mark |-> None, known |-> {}, count |-> 0]

Init ==
    /\ log = <<Event("join", "A", 1)>> /\ next = 2
    /\ puts = {} /\ marks = {} /\ deltas = {} /\ chain = {1}
    /\ waiting = 0 /\ acked = {"A"} /\ gone = {}
    /\ look = NoLook /\ proof = FALSE /\ alarm = FALSE
    /\ claimed = FALSE /\ kept = FALSE
    /\ deleted = FALSE /\ unclaimed = FALSE /\ restores = 0
    /\ insert = 0 /\ same = FALSE /\ cut = FALSE
    /\ saved = {} /\ first = 0

\* CREATE TABLE on another server. It compares the table first, and a table
\* that has an end in the object storage takes nobody.
Join ==
    /\ Fact = "join" /\ ~deleted /\ "B" \notin Members(log) \cup acked \cup gone
    /\ Members(log) # {} /\ chain \subseteq Ids(log)
    /\ log' = Append(log, Event("join", "B", next)) /\ next' = next + 1
    /\ waiting' = next
    /\ UNCHANGED <<puts, marks, deltas, chain, acked, gone, look, proof, alarm,
                   claimed, kept, deleted, unclaimed, restores>>

SendDelta ==
    /\ chain \subseteq Ids(log)
    /\ \E i \in DOMAIN log :
        /\ log[i].t \in {"join", "insert"} /\ log[i].id \notin chain \cup deltas
        /\ deltas' = deltas \cup {log[i].id}
    /\ UNCHANGED <<log, next, puts, marks, chain, waiting, acked, gone, look, proof,
                   alarm, claimed, kept, deleted, unclaimed, restores>>

LandDelta ==
    /\ \E id \in deltas : deltas' = deltas \ {id} /\ chain' = chain \cup {id}
    /\ UNCHANGED <<log, next, puts, marks, waiting, acked, gone, look, proof, alarm,
                   claimed, kept, deleted, unclaimed, restores>>

\* The answer needs one more reply from Keeper in the session of the join,
\* after the delta is there. A new session does not know this statement.
Acknowledge ==
    /\ waiting # 0
    /\ waiting \in chain \/ Fault = "NoWait"
    /\ waiting' = 0 /\ acked' = acked \cup {"B"}
    /\ UNCHANGED <<log, next, puts, marks, deltas, chain, gone, look, proof, alarm,
                   claimed, kept, deleted, unclaimed, restores>>

Claim ==
    /\ Fact = "claim" /\ ~claimed /\ ~unclaimed
    /\ log' = Append(log, Event("claim", "", next)) /\ next' = next + 1
    /\ claimed' = TRUE
    /\ UNCHANGED <<puts, marks, deltas, chain, waiting, acked, gone, look, proof, alarm,
                   kept, deleted, unclaimed, restores>>

\* In the order of the numbers, so a mark stands for all that Keeper has
\* confirmed before it.
Announce ==
    /\ Count(log) < MaxMarks
    /\ IF Count(log) = 0 THEN TRUE ELSE <<Count(log), Marks(log)[Count(log)].id>> \in marks
    /\ log' = Append(log, Event("mark", "", next)) /\ next' = next + 1
    /\ puts' = puts \cup {<<Count(log) + 1, next>>}
    /\ UNCHANGED <<marks, deltas, chain, waiting, acked, gone, look, proof, alarm,
                   claimed, kept, deleted, unclaimed, restores>>

\* It can arrive at any time, also after Keeper has gone back.
LandMark ==
    /\ \E p \in puts :
        /\ puts' = puts \ {p}
        /\ marks' = IF Fault = "Rewrite" THEN {p}
                    ELSE IF \E o \in marks : o[1] = p[1] THEN marks ELSE marks \cup {p}
    /\ UNCHANGED <<log, next, deltas, chain, waiting, acked, gone, look, proof, alarm,
                   claimed, kept, deleted, unclaimed, restores>>

\* The writer sees in its session that the mark is there, and that it is the
\* newest one. An older Keeper can write a number again that was deleted.
Confirm ==
    /\ ~kept
    /\ \E i, j \in DOMAIN log :
        /\ i < j /\ log[i].t = "claim" /\ log[j].t = "mark"
        /\ \E m \in marks : /\ m[2] = log[j].id
                            /\ m = Newest(marks) \/ Fault = "MarkIsThere"
    /\ kept' = TRUE
    /\ UNCHANGED <<log, next, puts, marks, deltas, chain, waiting, acked, gone, look, proof,
                   alarm, claimed, deleted, unclaimed, restores>>

Purge ==
    /\ proof /\ Cardinality(marks) > 1
    /\ marks' = {Newest(marks)}
    /\ UNCHANGED <<log, next, puts, deltas, chain, waiting, acked, gone, look, proof, alarm,
                   claimed, kept, deleted, unclaimed, restores>>

Judge(mark, known, count) ==
    LET good == CASE Fault = "CompareNumbers" -> mark # None /\ mark[1] <= count
                  [] Fault = "LookAtNext" -> ~\E m \in marks : m[1] = count + 1
                  [] Fault = "AnyKnownMark" -> mark \in known
                  [] OTHER -> mark \in known /\ mark[1] > first
        older == mark[1] > count \/ \E k \in known : k[1] = mark[1] /\ k # mark
    IN /\ proof' = good
       /\ alarm' = (alarm \/ (IF Fault = "DoubtIsAlarm" THEN ~good /\ mark # None ELSE older))
       /\ look' = NoLook

LookOnce ==
    /\ look.step = "none" /\ ~proof
    /\ look' = IF Fault = "KeeperFirst"
               THEN [step |-> "read", mark |-> None, known |-> Known(log), count |-> Count(log)]
               ELSE [step |-> "listed", mark |-> Newest(marks), known |-> {}, count |-> 0]
    /\ UNCHANGED <<log, next, puts, marks, deltas, chain, waiting, acked, gone, proof, alarm,
                   claimed, kept, deleted, unclaimed, restores>>

LookAgain ==
    /\ look.step # "none"
    /\ IF look.step = "read"
       THEN Judge(Newest(marks), look.known, look.count)
       ELSE Judge(look.mark, Known(log), Count(log))
    /\ UNCHANGED <<log, next, puts, marks, deltas, chain, waiting, acked, gone,
                   claimed, kept, deleted, unclaimed, restores>>

\* The user removes the replica of one server, and never means the others.
\* Without a proof only the local table goes.
Drop ==
    /\ Fact = "join" /\ ~deleted
    /\ \E s \in Members(log) \ gone :
        /\ gone' = gone \cup {s}
        /\ IF Members(log) # {s}
           THEN /\ log' = Append(log, Event("leave", s, next)) /\ next' = next + 1
                /\ UNCHANGED deleted
           ELSE /\ deleted' = (/\ proof \/ Fault = "NoProof"
                               /\ chain \subseteq Ids(log) \/ Fault = "NoComparison")
                /\ UNCHANGED <<log, next>>
    /\ UNCHANGED <<puts, marks, deltas, chain, waiting, acked, look, proof, alarm,
                   claimed, kept, unclaimed, restores>>

\* A cleaner that finds no reason in Keeper to keep the objects.
Clean ==
    /\ Fact = "claim" /\ ~unclaimed /\ \A i \in DOMAIN log : log[i].t # "claim"
    /\ proof \/ Fault = "NoProof"
    /\ unclaimed' = TRUE
    /\ UNCHANGED <<log, next, puts, marks, deltas, chain, waiting, acked, gone, look, proof,
                   alarm, claimed, kept, deleted, restores>>

\* All sessions end, and with them what was proven or read in them. A copy
\* that knows an insert is started within a day after one that does not know
\* it. Later a sweep can have deleted the objects, as RECOVERY.md says.
Restore ==
    /\ restores < MaxRestores
    /\ \E l \in saved \cup {log} : \E n \in 1..Len(l) :
        /\ l # log \/ n < Len(l)
        /\ ~(cut /\ insert \in Ids(SubSeq(l, 1, n)))
        /\ log' = SubSeq(l, 1, n)
    /\ saved' = saved \cup {log} /\ first' = Count(log')
    /\ restores' = restores + 1 /\ same' = FALSE
    /\ look' = NoLook
    /\ proof' = (proof /\ Fault = "ProofOutlivesSession")
    /\ waiting' = IF Fault = "AnswerInNextSession" THEN waiting ELSE 0
    /\ UNCHANGED <<next, puts, marks, deltas, chain, acked, gone, alarm, claimed, kept,
                   deleted, unclaimed, insert, cut>>

Others == <<puts, marks, deltas, chain, waiting, acked, gone, look, proof, alarm,
            claimed, kept, deleted, unclaimed, restores, saved, first>>

SendInsert ==
    /\ Fact = "insert" /\ insert = 0
    /\ insert' = next /\ next' = next + 1 /\ same' = TRUE
    /\ log' = Append(log, Event("insert", "", next)) \/ log' = log
    /\ UNCHANGED cut /\ UNCHANGED Others

\* The server deletes the objects of its own insert that has failed. A
\* refusal counts only in the session that has sent the insert.
Discard ==
    /\ insert # 0 /\ ~cut /\ insert \notin Ids(log)
    /\ same \/ (Fault = "DiscardInNextSession" /\ proof /\ chain \subseteq Ids(log))
    /\ cut' = TRUE
    /\ UNCHANGED <<log, next, insert, same>> /\ UNCHANGED Others

\* An orphan is at least one day old. No request takes so long.
Sweep ==
    /\ insert # 0 /\ ~cut /\ insert \notin Ids(log) \cup deltas
    /\ proof /\ (chain \subseteq Ids(log) \/ Fault = "SweepWithoutComparison")
    /\ cut' = TRUE
    /\ UNCHANGED <<log, next, insert, same>> /\ UNCHANGED Others

Next ==
    \/ /\ \/ Join \/ SendDelta \/ LandDelta \/ Acknowledge \/ Claim \/ Announce \/ LandMark
          \/ Confirm \/ Purge \/ LookOnce \/ LookAgain \/ Drop \/ Clean
       /\ UNCHANGED Rest
    \/ Restore \/ SendInsert \/ Discard \/ Sweep

\* The table goes only after every replica that was confirmed to a user.
KeepsTable == deleted => acked \subseteq gone
\* A fact is safe as soon as a mark after it is confirmed.
KeepsClaim == (unclaimed /\ claimed) => ~kept
\* Every object that the newest recoverable state names exists.
ObjectsAreThere == ~(cut /\ insert \in chain)
NoFalseAlarm == alarm => restores > 0
\* To see that the model can delete at all.
NeverDeletes == ~deleted /\ ~unclaimed /\ ~cut
=============================================================================
