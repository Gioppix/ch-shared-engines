----------------------------- MODULE Leftovers -----------------------------
EXTENDS Naturals, FiniteSets

\* Table A was recovered from P and uses objects of both. Its root drops it,
\* and then its Keeper can be lost at any time, or come back. A cleaner
\* under another root (2) may delete the objects as soon as the permanent
\* objects prove that no table can need them. It asks no Keeper.
\* Root 1 can also come back with an older copy in which A is a table.
\* X is a recovery of A that began before the drop, in a third Keeper. B
\* brings A back after the drop. Both can be paused at every step.
CONSTANT Fault
Cleaners == {1, 2}
Objects == {"P", "A"}

VARIABLES ending, after, endings, afters, dropped, chain, gone, shared, pc, attempt, back, old

vars == <<ending, after, endings, afters, dropped, chain, gone, shared, pc, attempt, back, old>>

Init ==
    /\ ending = "none" /\ after = "none"
    /\ endings = {} /\ afters = {}
    /\ dropped = FALSE /\ chain = TRUE /\ gone = {} /\ shared = FALSE
    /\ pc = [c \in Cleaners |-> "look"]
    /\ attempt = "start" /\ back = "start" /\ old = "start"

Drop ==
    /\ ~dropped /\ ending = "none"
    /\ dropped' = TRUE
    /\ ending' = "dropped" /\ endings' = endings \cup {"dropped"}
    /\ UNCHANGED <<after, afters, chain, gone, shared, pc, attempt, back, old>>

\* A table that uses an object of A, and only the Keeper of root 1 knows it.
Share ==
    /\ Fault = "SilentShare" /\ ending = "none" /\ ~dropped
    /\ shared' = TRUE
    /\ UNCHANGED <<ending, after, endings, afters, dropped, chain, gone, pc, attempt, back, old>>

Look(c) ==
    /\ pc[c] = "look"
    /\ Fault = "OnlyOwner" => c = 1
    /\ ending = "dropped" \/ (Fault = "NoEnd" /\ c = 2)
    /\ pc' = [pc EXCEPT ![c] = IF Fault = "BeforeDecision" /\ c = 2 THEN "delete" ELSE "decide"]
    /\ UNCHANGED <<ending, after, endings, afters, dropped, chain, gone, shared, attempt, back, old>>

\* The write is refused, or its reply is lost, or it succeeds. In each case
\* the next step reads what was decided.
Decide(c) ==
    /\ pc[c] = "decide"
    /\ after' = IF after = "none" \/ (Fault = "Overwrite" /\ c = 2) THEN "deleted" ELSE after
    /\ afters' = afters \cup {after'}
    /\ pc' = [pc EXCEPT ![c] = IF Fault = "AssumeDecision" /\ c = 2 THEN "delete" ELSE "read"]
    /\ UNCHANGED <<ending, endings, dropped, chain, gone, shared, attempt, back, old>>

Read(c) ==
    /\ pc[c] = "read"
    /\ pc' = [pc EXCEPT ![c] = IF after = "deleted" THEN "delete" ELSE "stop"]
    /\ UNCHANGED <<ending, after, endings, afters, dropped, chain, gone, shared, attempt, back, old>>

\* Any time can pass after the permission.
Delete(c) ==
    /\ pc[c] = "delete"
    /\ \E o \in Objects \ gone :
        /\ ~(c = 1 /\ shared /\ o = "A")
        /\ gone' = gone \cup {o}
    /\ UNCHANGED <<ending, after, endings, afters, dropped, chain, shared, pc, attempt, back, old>>

Finish(c) ==
    /\ pc[c] = "delete" /\ gone = Objects
    /\ chain' = FALSE
    /\ pc' = [pc EXCEPT ![c] = "stop"]
    /\ IF Fault = "ForgetEnd"
       THEN ending' = "none" /\ after' = "none"
       ELSE UNCHANGED <<ending, after>>
    /\ UNCHANGED <<endings, afters, dropped, gone, shared, attempt, back, old>>

\* A is registered, and P is cleaned before anything is decided.
EarlyPredecessor ==
    /\ Fault = "EarlyPredecessor" /\ pc[2] = "decide" /\ "P" \notin gone
    /\ gone' = gone \cup {"P"}
    /\ UNCHANGED <<ending, after, endings, afters, dropped, chain, shared, pc, attempt, back, old>>

\* The older copy knows nothing of the drop. Only the objects can tell.
Return ==
    /\ old = "start" /\ dropped
    /\ old' = IF (ending = "none" /\ chain) \/ Fault = "IgnoreEnd" THEN "table" ELSE "readonly"
    /\ UNCHANGED <<ending, after, endings, afters, dropped, chain, gone, shared, pc, attempt, back>>

\* X announces itself and looks for the end of A, then reads the state.
Begin ==
    /\ attempt = "start"
    /\ attempt' = IF ending = "none" /\ chain THEN "built" ELSE "stop"
    /\ UNCHANGED <<ending, after, endings, afters, dropped, chain, gone, shared, pc, back, old>>

Recover ==
    /\ attempt = "built"
    /\ ending' = IF ending = "none" THEN "X" ELSE ending
    /\ endings' = endings \cup {ending'}
    /\ attempt' = IF ending' = "X" THEN "published" ELSE "stop"
    /\ UNCHANGED <<after, afters, dropped, chain, gone, shared, pc, back, old>>

BeginBack ==
    /\ back = "start" /\ ending = "dropped" /\ chain
    /\ back' = IF after = "none" THEN "built" ELSE "stop"
    /\ UNCHANGED <<ending, after, endings, afters, dropped, chain, gone, shared, pc, attempt, old>>

BringBack ==
    /\ back = "built"
    /\ after' = IF after = "none" THEN "B" ELSE after
    /\ afters' = afters \cup {after'}
    /\ back' = IF after' = "B" THEN "published" ELSE "stop"
    /\ UNCHANGED <<ending, endings, dropped, chain, gone, shared, pc, attempt, old>>

Clean(c) == Look(c) \/ Decide(c) \/ Read(c) \/ Delete(c) \/ Finish(c)
Next ==
    \/ Drop \/ Share \/ EarlyPredecessor \/ Return \/ Begin \/ Recover \/ BeginBack \/ BringBack
    \/ \E c \in Cleaners : Clean(c)

\* Nobody relies on root 1: its Keeper can be lost for good.
Spec == Init /\ [][Next]_vars /\ WF_vars(Clean(2))

Once == Cardinality(endings) <= 1 /\ Cardinality(afters) <= 1
IsTable ==
    \/ ending = "none" /\ ~dropped
    \/ attempt = "published" \/ back = "published" \/ old = "table"
ObjectsAreThere == (IsTable => gone = {}) /\ (shared => "A" \notin gone)
CanComeBack == (ending = "dropped" /\ after = "none") => gone = {}
EventuallyGone == (ending = "dropped") ~> (gone = Objects \/ back = "published")
=============================================================================
