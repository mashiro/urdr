---------------------------- MODULE Cells ----------------------------
EXTENDS Naturals, Sequences
CONSTANT Fault
VARIABLES owner, accepted, log, receipt, ack, live
vars == <<owner,accepted,log,receipt,ack,live>>
CellsSet == {1,2}
Init == /\ owner=[c \in CellsSet |-> 0] /\ accepted={}
        /\ log=[c \in CellsSet |-> <<>>]
        /\ receipt={} /\ ack=[c \in CellsSet |-> 0] /\ live={}
Bind(c,s) ==
 /\ owner[c] \in {0,s} \/ Fault="rebind"
 /\ owner'=[owner EXCEPT ![c]=s]
 /\ accepted'=accepted \cup {<<c,s>>}
 /\ UNCHANGED <<log,receipt,ack,live>>
AppendRow(c) ==
 /\ owner[c]=c /\ Len(log[c])<2
 /\ log'=[log EXCEPT ![c]=Append(@,<<owner[c],Len(@)+1>>)]
 /\ UNCHANGED <<owner,accepted,receipt,ack,live>>
Pull(c) ==
 /\ c \notin live /\ ack[c]<Len(log[c])
 /\ live'=live \cup {c}
 /\ UNCHANGED <<owner,accepted,receipt,ack,log>>
Persist(c) ==
 LET row == log[c][ack[c]+1] IN
 /\ c \in live
 /\ receipt'=receipt \cup {row}
 /\ UNCHANGED <<owner,accepted,live,ack,log>>
Recover(c) ==
 /\ c \in live /\ live'=live \ {c}
 /\ UNCHANGED <<owner,accepted,log,receipt,ack>>
Ack(c) ==
 /\ c \in live
 /\ <<IF Fault="scope" THEN 3-c ELSE c,ack[c]+1>> \in receipt
 /\ ack'=[ack EXCEPT ![c]=@+1] /\ live'=live \ {c}
 /\ UNCHANGED <<owner,accepted,log,receipt>>
Next == (\E c \in CellsSet: (\E s \in CellsSet: Bind(c,s)) \/ AppendRow(c)
         \/ Pull(c) \/ Persist(c) \/ Recover(c) \/ Ack(c)) \/ UNCHANGED vars
Pinned == \A p \in accepted: owner[p[1]]=p[2]
Durable == \A c \in CellsSet: \A i \in 1..ack[c]: log[c][i] \in receipt
=============================================================================
