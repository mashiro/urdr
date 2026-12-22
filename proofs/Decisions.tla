--------------------------- MODULE Decisions ---------------------------
EXTENDS Naturals, Sequences, FiniteSets
CONSTANT Fault
VARIABLES log, saved, pc, expected, reply, ids, payload, lost
vars == <<log,saved,pc,expected,reply,ids,payload,lost>>
Clients == 1..2
Init == /\ log = <<>> /\ saved=[k \in Clients |-> 0]
        /\ pc=[i \in Clients |-> "read"] /\ expected=[i \in Clients |-> 0]
        /\ reply=[i \in Clients |-> 0] /\ ids \in {<<1,1>>,<<1,2>>}
        /\ payload \in {<<1,1>>,<<1,2>>} /\ lost={}
Read(i) == /\ pc[i]="read"
           /\ \E prefix \in 0..Len(log): expected'=[expected EXCEPT ![i]=prefix]
           /\ pc'=[pc EXCEPT ![i]="commit"]
           /\ UNCHANGED <<log,saved,reply,ids,payload,lost>>
Commit(i) ==
 LET k == ids[i] IN
 /\ pc[i]="commit" /\ Len(log)<3
 /\ saved[k]=0 \/ Fault="dedup"
 /\ expected[i]=Len(log) \/ Fault="cas"
 /\ log'=Append(log,<<k,payload[i],expected[i]>>)
 /\ saved'=[saved EXCEPT ![k]=Len(log)+1]
 /\ pc'=[pc EXCEPT ![i]="pending"]
 /\ UNCHANGED <<expected,reply,ids,payload,lost>>
Conflict(i) == /\ pc[i]="commit" /\ expected[i]#Len(log)
               /\ saved[ids[i]]=0
               /\ pc'=[pc EXCEPT ![i]="read"]
               /\ UNCHANGED <<log,saved,expected,reply,ids,payload,lost>>
Resolve(i) ==
 LET v == saved[ids[i]] IN
 /\ pc[i] \in {"commit","lookup","pending"} /\ v>0
 /\ reply'=[reply EXCEPT ![i]=IF log[v][2]#payload[i] THEN 0
                 ELSE IF Fault="latest" /\ pc[i]="lookup" THEN Len(log) ELSE v]
 /\ pc'=[pc EXCEPT ![i]="done"]
 /\ UNCHANGED <<log,saved,expected,ids,payload,lost>>
Lose(i) == /\ pc[i]="pending" /\ i \notin lost
           /\ pc'=[pc EXCEPT ![i]="lookup"] /\ lost'=lost \cup {i}
           /\ UNCHANGED <<log,saved,expected,reply,ids,payload>>
Next == (\E i \in Clients: Read(i) \/ Commit(i) \/ Conflict(i) \/ Resolve(i) \/ Lose(i)) \/ UNCHANGED vars
Fresh == \A v \in 1..Len(log): log[v][3]+1=v
Unique == Cardinality({log[v][1]: v \in 1..Len(log)})=Len(log)
Original == \A i \in Clients: pc[i]="done" =>
 LET v == saved[ids[i]] IN reply[i]=(IF log[v][2]=payload[i] THEN v ELSE 0)
=============================================================================
