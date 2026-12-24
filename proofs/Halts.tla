---------------------------- MODULE Halts ----------------------------
\* One subscriber on two shards. Contracts 1 and 2 are fixed groups, 0 is a
\* Reactor. An audit reads a page of lanes and halts the damaged ones later. An
\* operator clears a damaged or halted lane, also between the two steps. The
\* start record stays then. The contract itself can get lost.
EXTENDS Naturals
CONSTANT Fault
VARIABLES record, start, lane, seen, owner, sound, kept
vars == <<record,start,lane,seen,owner,sound,kept>>
Shards == {1,2}
Nobody == 3
Missing == [state |-> "missing", contract |-> 0]
Running(c) == [state |-> "ok", contract |-> c]
Init == /\ record=0 /\ start=Nobody /\ lane=[j \in Shards |-> Missing] /\ seen={}
        /\ owner=Nobody /\ sound=TRUE /\ kept=TRUE
Started == start#Nobody \/ \E j \in Shards: lane[j].state#"missing"
\* A lane or the start record names a fixed group.
Named == start \in {1,2} \/ \E j \in Shards: lane[j].contract#0
\* c starts the lanes that are missing, or goes on with the others.
Start(c) == /\ lane'=[j \in Shards |-> IF lane[j].state="missing" THEN Running(c) ELSE lane[j]]
            /\ start'=IF start=Nobody THEN c ELSE start
            /\ owner'=IF owner=Nobody THEN c ELSE owner
Register(c) ==
 LET known == IF Fault="lane" THEN lane[1].contract ELSE record IN
 /\ record#0 \/ ~Named \/ Fault="lost"
 /\ known=c \/ (known=0 /\ (~Started \/ Fault="lane"))
 /\ record'=(IF c=0 THEN record ELSE c) /\ Start(c)
 /\ sound'=(sound /\ owner \in {Nobody,c}) /\ UNCHANGED <<seen,kept>>
Lose == /\ record#0 /\ record'=0 /\ UNCHANGED <<start,lane,seen,owner,sound,kept>>
\* A Reactor starts with its first grant, without a registration. That grant
\* begins at the first event, so it must not start a lane that was cleared.
Grant(j,c) ==
 \/ /\ lane[j]=Running(c)
    /\ sound'=(sound /\ owner=c) /\ UNCHANGED <<record,start,lane,seen,owner,kept>>
 \/ /\ c=0 /\ lane[j].state="missing" /\ (~Started \/ Fault="clear")
    /\ Start(c) /\ sound'=(sound /\ owner=Nobody) /\ UNCHANGED <<record,seen,kept>>
\* The damaged row may have lost its contract.
Damage(j) == /\ lane[j].state="ok"
             /\ \E c \in {0,lane[j].contract}:
                  lane'=[lane EXCEPT ![j]=[state |-> "bad", contract |-> c]]
             /\ UNCHANGED <<record,start,seen,owner,sound,kept>>
Read(j) == /\ lane[j].state="bad" /\ seen'=seen \cup {j}
           /\ UNCHANGED <<record,start,lane,owner,sound,kept>>
Halt(j) ==
 LET halts == lane[j].state="bad" \/ Fault="stale" IN
 /\ j \in seen /\ seen'=seen \ {j}
 /\ lane'=IF halts THEN [lane EXCEPT ![j].state="halted"] ELSE lane
 /\ kept'=(kept /\ (halts => lane[j].state \in {"bad","halted"}))
 /\ UNCHANGED <<record,start,owner,sound>>
Clear(j) == /\ lane[j].state \in {"bad","halted"}
            /\ lane'=[lane EXCEPT ![j]=Missing]
            /\ UNCHANGED <<record,start,seen,owner,sound,kept>>
Next == (\E c \in 0..2: Register(c)) \/ Lose
     \/ (\E j \in Shards: (\E c \in 0..2: Grant(j,c)) \/ Damage(j) \/ Read(j) \/ Halt(j) \/ Clear(j))
     \/ UNCHANGED vars
\* Only the contract that started the subscriber registers and gets grants. A
\* cleared lane starts with a registration.
Owned == sound
\* An audit halts no lane that was repaired since it read the page.
Kept == kept
=============================================================================
