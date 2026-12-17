---------------------------- MODULE Cursor ----------------------------
EXTENDS Naturals, Sequences
CONSTANTS Copies, Deduplicate
VARIABLES n, times, queues, seen, cursor
vars == <<n,times,queues,seen,cursor>>
Init == /\ n \in 1..3 /\ times \in [1..n -> 1..3]
        /\ queues=[i \in 1..(IF Deduplicate THEN 1 ELSE Copies) |-> 1]
        /\ seen = <<>> /\ cursor=0
Best(i) == /\ queues[i]<=n
           /\ \A j \in DOMAIN queues: queues[j]<=n =>
              (times[queues[i]]<times[queues[j]] \/
               (times[queues[i]]=times[queues[j]] /\ i<=j))
Emit(i) == /\ Best(i) /\ seen'=Append(seen,queues[i])
           /\ queues'=[queues EXCEPT ![i]=@+1]
           /\ cursor'=queues[i] /\ UNCHANGED <<n,times>>
Next == (\E i \in DOMAIN queues: Emit(i)) \/ UNCHANGED vars
Once == Len(seen)<=n /\ (\A i \in DOMAIN seen: seen[i]=i)
Ordered == \A i \in 2..Len(seen): seen[i]>=seen[i-1]
=============================================================================
