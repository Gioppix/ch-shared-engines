----------------------------- MODULE EpochLife -----------------------------
EXTENDS Naturals

\* One open epoch. A different process wants to remove it in a join or
\* a drop. Only observation can authorize it here. Durations are ticks.
CONSTANT Fault
VARIABLES phase, owner, elapsed, silent, children, signs, snapshot,
          restarted, evidence, missed, sinceRestart, sinceSeen, offline

Observer == 9 - owner
Longer == IF Observer > owner THEN Observer ELSE owner
Wait == CASE Fault = "OwnTimeout" -> Observer
          [] Fault = "OwnerTimeout" -> owner
          [] Fault = "OldWait" -> Longer
          [] Fault = "ShortWait" -> Longer + (owner \div 3) - 1
          [] Fault = "ObserverPeriod" -> Longer + (Observer \div 3)
          [] OTHER -> Longer + (owner \div 3)
Period == CASE Fault = "SlowSign" -> owner
            [] Fault = "SlowerSign" -> 2 * owner
            [] Fault = "HalfTimeout" -> owner \div 2
            [] OTHER -> owner \div 3
Versions == [cv |-> children, v |-> signs]
Reading == phase \in {"observe", "ready"}
Taken == phase = "taken"

Init ==
    /\ owner \in {3, 6}
    /\ phase \in {"active", "absent"}
    /\ children = 0 /\ signs = 0 /\ elapsed = 0 /\ silent = 0
    /\ snapshot = Versions
    /\ sinceRestart = 0 /\ sinceSeen = 0 /\ offline = FALSE
    /\ restarted = FALSE /\ evidence = FALSE /\ missed = FALSE

\* The old session's last ephemeral disappears. Even if the owner never
\* returns, a child version read before this step is already stale.
Disappear ==
    /\ phase = "active"
    /\ children' = children + 1 /\ phase' = "absent"
    /\ UNCHANGED <<owner, elapsed, silent, signs, snapshot, restarted, evidence, missed, sinceRestart, sinceSeen, offline>>

Observe ==
    /\ phase = "absent"
    /\ snapshot' = IF Fault = "EarlyVersions" THEN snapshot ELSE Versions
    /\ phase' = "observe"
    /\ UNCHANGED <<owner, elapsed, silent, children, signs, restarted, evidence, missed, sinceRestart, sinceSeen, offline>>

\* One tick of an open epoch without `active`. A short session can
\* end immediately after the table's first request. With a newer Keeper
\* a due sign still succeeds during the pause for a refused allocation.
\* A Keeper that refuses the sign itself gives no proof of life.
Tick(mode) ==
    LET due == silent + 1 >= Period
        opportunity == due /\ mode \in {"paused", "short", "steady"}
        timer == IF (Fault = "SessionClock" /\ mode = "short")
                    \/ (Fault = "LateReturn" /\ offline)
                 THEN 0 ELSE silent + 1
        send == /\ timer >= Period
                /\ mode \in {"paused", "short", "steady"}
                /\ Fault # "NoSign"
                /\ (Fault # "PauseSign" \/ mode # "paused")
        blink == mode = "blink"
    IN
    /\ phase = "observe" /\ elapsed < Wait
    /\ elapsed' = elapsed + 1
    /\ sinceRestart' = sinceRestart + 1
    \* Count contact independently of the sign timer, even before a sign is due.
    /\ sinceSeen' = IF mode \in {"paused", "short", "steady", "blink"} THEN 0 ELSE sinceSeen + 1
    /\ offline' = (mode = "away")
    /\ silent' = IF send \/ blink THEN 0 ELSE silent + 1
    /\ signs' = IF send THEN signs + 1 ELSE signs
    \* A reconnect and its expiry can both fall between two reads.
    /\ children' = IF blink THEN children + 2 ELSE children
    /\ evidence' = (evidence \/ send \/ blink)
    /\ missed' = (missed \/ (opportunity /\ ~send))
    /\ UNCHANGED <<phase, owner, snapshot, restarted>>

\* The observer may lose its session once. Repeating the multi-read
\* starts a new interval. Earlier evidence can no longer protect it.
Restart ==
    /\ Reading /\ ~restarted /\ elapsed > 0
    /\ restarted' = TRUE
    /\ sinceRestart' = 0
    /\ IF Fault = "KeepClock"
       THEN UNCHANGED <<phase, elapsed, snapshot, evidence, missed>>
       ELSE /\ phase' = "observe" /\ elapsed' = 0 /\ snapshot' = Versions
            /\ evidence' = FALSE /\ missed' = FALSE
    /\ UNCHANGED <<owner, silent, children, signs, sinceSeen, offline>>

\* The decision to send is local. One accepted write can still race
\* the final Keeper multi, after the last read by the observer.
Prepare ==
    /\ phase = "observe" /\ elapsed >= Wait
    /\ phase' = "ready"
    /\ UNCHANGED <<owner, elapsed, silent, children, signs, snapshot, restarted, evidence, missed, sinceRestart, sinceSeen, offline>>

Race(kind) ==
    /\ phase = "ready" /\ ~evidence
    /\ signs' = IF kind = "sign" THEN signs + 1 ELSE signs
    /\ children' = IF kind = "blink" THEN children + 2 ELSE children
    /\ evidence' = TRUE
    /\ sinceSeen' = 0
    /\ UNCHANGED <<phase, owner, elapsed, silent, snapshot, restarted, missed, sinceRestart, offline>>

Decide ==
    /\ phase = "ready"
    /\ phase' = IF (children = snapshot.cv \/ Fault = "SkipChildren")
                   /\ (signs = snapshot.v \/ Fault = "SkipSign")
                THEN "taken" ELSE "refused"
    /\ UNCHANGED <<owner, elapsed, silent, children, signs, snapshot, restarted, evidence, missed, sinceRestart, sinceSeen, offline>>

Next ==
    \/ Disappear \/ Observe \/ Restart \/ Prepare \/ Decide
    \/ \E m \in {"away", "paused", "short", "steady", "refused", "blink"} : Tick(m)
    \/ \E k \in {"blink", "sign"} : Race(k)

Protected == Taken => ~evidence
SignsDue == Taken => ~missed
FullInterval == Taken => sinceRestart >= owner /\ sinceRestart >= Observer
\* Contact in tick m can last until just before m + 1. At the start
\* of tick n only n - m - 1 complete ticks without contact are certain.
LastContact == Taken => sinceSeen > owner
Quiet == phase = "refused" => evidence
NoQuietWitness == Fault # "QuietProbe" \/ ~(Taken /\ children = 1 /\ restarted)
NoBoundaryWitness == Fault # "BoundaryProbe" \/ ~(Taken /\ owner = 6 /\ elapsed = 8 /\ sinceSeen = 7 /\ ~restarted)
=============================================================================
