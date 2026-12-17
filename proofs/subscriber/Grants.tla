---------------------------- MODULE Grants ----------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLES ack, gen, live, endAt, processed, receipt, accepted, high
vars == <<ack,gen,live,endAt,processed,receipt,accepted,high>>
Tickets == 1..3
Init == /\ ack=0 /\ gen=0 /\ live=FALSE /\ endAt=[i \in Tickets |-> 0]
        /\ processed=[i \in Tickets |-> 0] /\ receipt={} /\ accepted=TRUE /\ high=0
Grant == /\ ~live /\ ack<3 /\ gen<3 /\ gen'=gen+1 /\ live'=TRUE
         /\ \E last \in (ack+1)..3: endAt'=[endAt EXCEPT ![gen+1]=last]
         /\ processed'=[processed EXCEPT ![gen+1]=ack]
         /\ UNCHANGED <<ack,receipt,accepted,high>>
Effect(i) == /\ i<=gen /\ processed[i]<endAt[i]
             /\ receipt'=receipt \cup {processed[i]+1}
             /\ processed'=[processed EXCEPT ![i]=@+1]
             /\ UNCHANGED <<ack,gen,live,endAt,accepted,high>>
Expire == /\ live /\ live'=FALSE /\ UNCHANGED <<ack,gen,endAt,processed,receipt,accepted,high>>
Ack(i) == /\ i<=gen /\ (processed[i]=endAt[i] \/ Fault="early")
          /\ ((live /\ i=gen) \/ Fault="late")
          /\ accepted'=(live /\ i=gen) /\ ack'=endAt[gen] /\ live'=FALSE
          /\ high'=IF high>ack' THEN high ELSE ack'
          /\ UNCHANGED <<gen,endAt,processed,receipt>>
Next == Grant \/ Expire \/ (\E i \in Tickets: Effect(i) \/ Ack(i)) \/ UNCHANGED vars
Covered == 1..ack \subseteq receipt /\ ack=high
Fenced == accepted
=============================================================================
