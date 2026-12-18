---------------------------- MODULE Domain ----------------------------
EXTENDS Naturals, Sequences
CONSTANT Fault
VARIABLES shards, log, saved, applied, cursor
vars == <<shards,log,saved,applied,cursor>>
Types == {"cart","task"}
Lanes == 0..2
\* FNV-1a of type, zero byte and the common ID "same".
Lane(t,n) == (IF t="cart" THEN 635524227 ELSE 1614986674) % n
Key(t) == IF Fault="id" THEN "cart" ELSE t
Init == /\ shards \in 1..3
        /\ log=[j \in Lanes |-> <<>>]
        /\ saved=[t \in Types |-> 0]
        /\ applied={} /\ cursor=[j \in Lanes |-> 0]
\* Both types submit the same command ID once. A replay observes saved.
Write(t) ==
 LET j == Lane(t,shards) IN
 /\ saved[Key(t)]=0
 /\ saved'=[saved EXCEPT ![Key(t)]=Len(log[j])+1]
 /\ log'=[log EXCEPT ![j]=Append(@,t)]
 /\ UNCHANGED <<shards,applied,cursor>>
Ack(j) ==
 /\ cursor[j]<Len(log[j])
 /\ applied'=applied \cup {log[j][cursor[j]+1]}
 /\ cursor'=[k \in Lanes |-> IF k=j \/ Fault="cursor" THEN cursor[j]+1 ELSE cursor[k]]
 /\ UNCHANGED <<shards,log,saved>>
Next == (\E t \in Types: Write(t))
     \/ (\E j \in Lanes: Ack(j))
     \/ (Fault="resize" /\ shards' \in 1..3 /\ UNCHANGED <<log,saved,applied,cursor>>)
     \/ UNCHANGED vars
Original == \A t \in Types:
 LET j == Lane(t,shards) IN
 saved[Key(t)]=0 \/ (saved[Key(t)] \in 1..Len(log[j]) /\ log[j][saved[Key(t)]]=t)
Covered == \A j \in Lanes: cursor[j]<=Len(log[j]) /\
 (\A i \in 1..cursor[j]: log[j][i] \in applied)
========================================================================
