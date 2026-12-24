---------------------------- MODULE Halts ----------------------------
\* One subscriber on two shards. Contracts 1 and 2 are fixed groups, 0 is a
\* Reactor. An audit reads a page of lanes and halts the damaged ones later. An
\* operator clears a damaged or halted lane, also between the two steps.
EXTENDS Naturals
CONSTANT Fault
VARIABLES record, lane, seen, owner, sound, kept
vars == <<record,lane,seen,owner,sound,kept>>
Shards == {1,2}
Nobody == 3
Missing == [state |-> "missing", contract |-> 0]
Running(c) == [state |-> "ok", contract |-> c]
Init == /\ record=0 /\ lane=[j \in Shards |-> Missing] /\ seen={}
        /\ owner=Nobody /\ sound=TRUE /\ kept=TRUE
Started == \E j \in Shards: lane[j].state#"missing"
\* c starts the lanes that are missing, or goes on with the others.
Start(c) == /\ lane'=[j \in Shards |-> IF lane[j].state="missing" THEN Running(c) ELSE lane[j]]
            /\ owner'=IF owner=Nobody THEN c ELSE owner
            /\ sound'=(sound /\ owner \in {Nobody,c})
Register(c) ==
 LET known == IF Fault="lane" THEN lane[1].contract ELSE record IN
 /\ known=c \/ (known=0 /\ (~Started \/ Fault="lane"))
 /\ record'=c /\ Start(c) /\ UNCHANGED <<seen,kept>>
\* A Reactor starts with its first grant, without a registration.
Grant(j,c) ==
 \/ /\ lane[j]=Running(c)
    /\ sound'=(sound /\ owner=c) /\ UNCHANGED <<record,lane,seen,owner,kept>>
 \/ /\ c=0 /\ lane[j].state="missing" /\ (record=0 \/ Fault="clear")
    /\ Start(c) /\ UNCHANGED <<record,seen,kept>>
\* The damaged row may have lost its contract.
Damage(j) == /\ lane[j].state="ok"
             /\ \E c \in {0,lane[j].contract}:
                  lane'=[lane EXCEPT ![j]=[state |-> "bad", contract |-> c]]
             /\ UNCHANGED <<record,seen,owner,sound,kept>>
Read(j) == /\ lane[j].state="bad" /\ seen'=seen \cup {j}
           /\ UNCHANGED <<record,lane,owner,sound,kept>>
Halt(j) ==
 LET halts == lane[j].state="bad" \/ Fault="stale" IN
 /\ j \in seen /\ seen'=seen \ {j}
 /\ lane'=IF halts THEN [lane EXCEPT ![j].state="halted"] ELSE lane
 /\ kept'=(kept /\ (halts => lane[j].state \in {"bad","halted"}))
 /\ UNCHANGED <<record,owner,sound>>
\* A Reactor has no record. Clearing its last lane frees the name.
Clear(j) == /\ lane[j].state \in {"bad","halted"}
            /\ lane'=[lane EXCEPT ![j]=Missing]
            /\ owner'=IF record=0 /\ lane[3-j].state="missing" THEN Nobody ELSE owner
            /\ UNCHANGED <<record,seen,sound,kept>>
Next == (\E c \in {1,2}: Register(c))
     \/ (\E j \in Shards: (\E c \in 0..2: Grant(j,c)) \/ Damage(j) \/ Read(j) \/ Halt(j) \/ Clear(j))
     \/ UNCHANGED vars
\* Only the contract that started the subscriber registers and gets grants.
Owned == sound
\* An audit halts no lane that was repaired since it read the page.
Kept == kept
=============================================================================
