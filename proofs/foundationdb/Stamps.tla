---------------------------- MODULE Stamps ----------------------------
EXTENDS Naturals, Sequences, FiniteSets
CONSTANTS Fault, Single
VARIABLES widths, pc, view, done, log, stamp, cursor, seen
vars == <<widths,pc,view,done,log,stamp,cursor,seen>>
Groups == {1,2}
Keys(g) == IF Single THEN {2} ELSE IF g=1 THEN {1,2} ELSE {2,3}
Count(k,s) == IF k \in s THEN 0 ELSE widths[k]
Init == /\ widths \in [1..3 -> 0..2] /\ pc=[g \in Groups |-> "start"]
        /\ view=[g \in Groups |-> {}] /\ done={} /\ log = <<>>
        /\ stamp=0 /\ cursor=0 /\ seen = <<>>
Read(g) == /\ pc[g]="start" /\ view'=[view EXCEPT ![g]=done \cap Keys(g)]
           /\ pc'=[pc EXCEPT ![g]="stage"]
           /\ UNCHANGED <<widths,done,log,stamp,cursor,seen>>
Conflict(g) == /\ pc[g]="stage" /\ view[g]#(done \cap Keys(g))
               /\ pc'=[pc EXCEPT ![g]="start"]
               /\ UNCHANGED <<widths,done,log,stamp,cursor,seen,view>>
Commit(g) ==
 LET a == IF Single THEN Count(2,view[g]) ELSE Count(g,view[g])
     b == IF Single THEN 0 ELSE Count(g+1,view[g])
     rows == [i \in 1..(a+b) |-> <<stamp+1,
          IF Fault="reset" /\ i>a THEN i-a-1 ELSE i-1,
          IF Single THEN 2 ELSE IF i<=a THEN g ELSE g+1>>]
 IN /\ pc[g]="stage" /\ (view[g]=(done \cap Keys(g)) \/ Fault="blind")
    /\ pc'=[pc EXCEPT ![g]="finished"] /\ done'=done \cup Keys(g)
    /\ stamp'=stamp+1 /\ log'=log \o rows
    /\ UNCHANGED <<widths,view,cursor,seen>>
Consume ==
 LET i == cursor+1 IN
 /\ i<=Len(log)
 /\ seen'=IF Fault="stampOnly" /\ cursor>0 /\ log[i][1]=log[cursor][1]
           THEN seen ELSE Append(seen,log[i])
 /\ cursor'=i /\ UNCHANGED <<widths,pc,view,done,log,stamp>>
Next == (\E g \in Groups: Read(g) \/ Conflict(g) \/ Commit(g)) \/ Consume \/ UNCHANGED vars
Atomic == \A k \in 1..3: Cardinality({i \in 1..Len(log): log[i][3]=k})=
                           (IF k \in done THEN widths[k] ELSE 0)
Ordered == \A i \in 2..Len(log): log[i][1]>log[i-1][1] \/
         (log[i][1]=log[i-1][1] /\ log[i][2]=log[i-1][2]+1)
Resume == seen=SubSeq(log,1,cursor)
=============================================================================
