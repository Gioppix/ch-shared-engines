---------------------------- MODULE AlterOrder -----------------------------
EXTENDS Naturals, Sequences, FiniteSets

\* One partition. Columns 1 and 2 begin as "a" and "b", and column 3 can be
\* added later. A name can come back with another meaning. A part keeps the
\* names of its columns until a job rewrites it, and says with which version
\* of the schema it was written (meta) and which mutations it contains (ver).
\*
\* The rules:
\* 1. A statement that needs a mutation waits until all earlier ones are done,
\*    also those of UPDATE and DELETE.
\* 2. No job is assigned if its schema contains a later mutation that the
\*    part has not seen.
\* 3. A job fails if the part has a column that nobody has dropped or renamed.
\* 4. ADD COLUMN waits for the mutations of earlier ALTER statements. A merge
\*    converts a part, but its mutation still comes. If the old name belonged
\*    to a new column by then, the mutation would rename that one.
CONSTANTS Fault, MaxAlters
Names == {"a", "b", "c"}
VARIABLES next, schemas, mutations, parts, job,
          had        \* The columns that each insert had.
vars == <<next, schemas, mutations, parts, job, had>>

Now == Len(schemas)
Kinds == {"rename", "drop", "modify"}
Muts == {mutations[i] : i \in 1..Len(mutations)}
NoJob == [kind |-> "none"]

Init ==
    /\ next = 1 /\ mutations = <<>> /\ parts = {} /\ job = NoJob
    /\ schemas = <<[a |-> 1, b |-> 2, c |-> 0]>>
    /\ had = <<>>

Insert ==
    /\ Len(had) < 2
    /\ LET s == schemas[Now] IN
       /\ parts' = parts \cup {[lo |-> next, hi |-> next, ver |-> next, meta |-> Now,
                               has |-> {n \in Names : s[n] # 0}, rows |-> <<s>>, ins |-> <<Len(had) + 1>>]}
       /\ had' = Append(had, {s[n] : n \in Names} \ {0})
    /\ next' = next + 1
    /\ UNCHANGED <<schemas, mutations, job>>

Update ==
    /\ Cardinality({m \in Muts : m.alter = 0}) < 1
    /\ mutations' = Append(mutations, [num |-> next, kind |-> "update", from |-> "a", to |-> "a", alter |-> 0])
    /\ next' = next + 1
    /\ UNCHANGED <<schemas, parts, job, had>>

Done(m) == \A p \in parts : p.ver > m.num \/ p.ver = m.num

\* Rule 1. Such a statement waits for all mutations before it.
MayAlter ==
    \A m \in Muts :
        \/ Done(m)
        \/ Fault = "NoWait"
        \/ Fault \in {"WaitForAlters", "OnlyJobs", "OnlyWrites"} /\ m.alter = 0

Alter(kind, from, to) ==
    /\ Now <= MaxAlters /\ MayAlter
    /\ LET s == schemas[Now] IN
       /\ s[from] # 0
       /\ kind = "rename" => s[to] = 0
       /\ kind # "rename" => to = from
       /\ schemas' = Append(schemas,
             CASE kind = "rename" -> [s EXCEPT ![to] = s[from], ![from] = 0]
               [] kind = "drop" -> [s EXCEPT ![from] = 0]
               [] OTHER -> s)
    /\ mutations' = Append(mutations, [num |-> next, kind |-> kind, from |-> from, to |-> to, alter |-> Now + 1])
    /\ next' = next + 1
    /\ UNCHANGED <<parts, job, had>>

\* It has no mutation, so nothing has to be rewritten.
Add(name) ==
    /\ Now <= MaxAlters
    /\ \A i \in 1..Now : \A n \in Names : schemas[i][n] # 3
    /\ schemas[Now][name] = 0
    /\ Fault = "FreeAdd" \/ \A m \in Muts : Done(m) \/ m.alter = 0
    /\ schemas' = Append(schemas, [schemas[Now] EXCEPT ![name] = 3])
    /\ UNCHANGED <<next, mutations, parts, job, had>>

\* One command, by the names of the columns.
Apply(p, m) ==
    IF m.kind \notin {"rename", "drop"} \/ m.from \notin p.has THEN p
    ELSE LET kept == p.has \ {m.from} IN
         IF m.kind = "drop"
         THEN [p EXCEPT !.has = kept, !.rows = [i \in DOMAIN p.rows |-> [p.rows[i] EXCEPT ![m.from] = 0]]]
         ELSE [p EXCEPT !.has = kept \cup {m.to},
                        !.rows = [i \in DOMAIN p.rows |-> [p.rows[i] EXCEPT ![m.to] = p.rows[i][m.from], ![m.from] = 0]]]

RECURSIVE ApplyAll(_, _, _)
ApplyAll(p, i, chosen) ==
    IF i > Len(mutations) THEN p
    ELSE ApplyAll(IF mutations[i] \in chosen THEN Apply(p, mutations[i]) ELSE p, i + 1, chosen)

\* What a reader or a merge with the schema s converts.
Pending(p, s) == {m \in Muts : m.alter > p.meta /\ m.alter <= s}
Read(p, s) == ApplyAll(p, 1, Pending(p, s))
Fits(p, s) == [p EXCEPT !.has = {n \in p.has : schemas[s][n] # 0},
                        !.rows = [i \in DOMAIN p.rows |-> [n \in Names |-> IF schemas[s][n] = 0 THEN 0 ELSE p.rows[i][n]]]]

\* A rename is alone. Another command of an ALTER is the last one.
Todo(p) == {m \in Muts : m.num > p.ver}
MayTake(p, m) ==
    \A k \in Todo(p) : k.num < m.num => k.alter = 0 /\ m.kind # "rename"
Choose(p) == CHOOSE m \in Todo(p) : MayTake(p, m) /\ \A k \in Todo(p) : MayTake(p, k) => k.num <= m.num

AssignMutation(p) ==
    /\ job = NoJob /\ Todo(p) # {}
    /\ LET v == Choose(p).num IN
       \* Rule 2. The job would not know what this schema has renamed.
       /\ (\E m \in Pending(p, Now) : m.num > v) => Fault \in {"NoWait", "WaitForAlters", "OnlyWrites"}
       /\ job' = [kind |-> "mutate", part |-> p, ver |-> v, meta |-> Now]
    /\ UNCHANGED <<next, schemas, mutations, parts, had>>

FinishMutation ==
    /\ job.kind = "mutate"
    /\ LET p == job.part
           own == {m \in Muts : m.num > p.ver /\ m.num <= job.ver}
           known == {m \in Pending(p, job.meta) : m.num <= job.ver}
           result == ApplyAll(p, 1, own \cup known)
       IN \* Rule 3. A column that nobody has dropped or renamed is an error, and the part stays.
          /\ (\E n \in result.has : schemas[job.meta][n] = 0) => Fault \in {"NoWait", "WaitForAlters", "OnlyJobs"}
          /\ parts' = (parts \ {p}) \cup {[Fits(result, job.meta) EXCEPT !.ver = job.ver, !.meta = job.meta]}
    /\ job' = NoJob
    /\ UNCHANGED <<next, schemas, mutations, had>>

\* One step, since nothing else can change its sources.
Merge(p, q) ==
    /\ job = NoJob /\ p.hi < q.lo
    /\ {m \in Muts : m.num <= p.ver} = {m \in Muts : m.num <= q.ver}
    /\ LET x == Fits(Read(p, Now), Now)
           y == Fits(Read(q, Now), Now)
       IN parts' = (parts \ {p, q}) \cup {[lo |-> p.lo, hi |-> q.hi, ver |-> IF p.ver > q.ver THEN p.ver ELSE q.ver, meta |-> Now,
                                          has |-> {n \in Names : schemas[Now][n] # 0},
                                          rows |-> x.rows \o y.rows, ins |-> p.ins \o q.ins]}
    /\ UNCHANGED <<next, schemas, mutations, job, had>>

Next ==
    \/ Insert \/ Update \/ FinishMutation
    \/ \E kind \in Kinds : \E from, to \in Names : Alter(kind, from, to)
    \/ \E name \in Names : Add(name)
    \/ \E p \in parts : AssignMutation(p) \/ \E q \in parts : Merge(p, q)

Spec == Init /\ [][Next]_vars /\ WF_vars(FinishMutation) /\ WF_vars(\E p \in parts : AssignMutation(p))

\* A value is found under the present name of its column, and a column shows nothing of another one.
Kept ==
    \A p \in parts : LET r == Read(p, Now) IN
        \A i \in DOMAIN r.rows : \A n \in Names :
            LET id == schemas[Now][n] IN
            id # 0 => r.rows[i][n] = IF id \in had[p.ins[i]] THEN id ELSE 0

\* No job waits for ever.
Progress == <>[](\A m \in Muts : Done(m))
NoMergeWitness == Fault # "MergeProbe" \/ ~\E p \in parts : Len(p.rows) = 2 /\ Now > MaxAlters /\ \E m \in Muts : m.kind = "rename" /\ ~Done(m)
=============================================================================
