---------------------------- MODULE Handoff ----------------------------
EXTENDS Naturals, Sequences, FiniteSets
CONSTANT Fault
VARIABLES active, owner, phase, hops, history, truth, inbox, staged, retried
vars == <<active,owner,phase,hops,history,truth,inbox,staged,retried>>
Cells == {1,2}
Dst == 3-owner
Init == /\ active={1} /\ owner=1 /\ phase="idle" /\ hops=0
        /\ history=[c \in Cells |-> <<>>] /\ truth = <<>>
        /\ inbox = <<>> /\ staged=FALSE /\ retried={}
Write(c) == /\ c \in active /\ Len(truth)<4
            /\ history'=[history EXCEPT ![c]=Append(@,c)]
            /\ truth'=Append(truth,c)
            /\ UNCHANGED <<owner,active,phase,hops,inbox,staged,retried>>
Schedule == /\ phase="idle" /\ hops<2 /\ phase'="export"
            /\ UNCHANGED <<owner,active,hops,history,truth,inbox,staged,retried>>
Fence == /\ phase="export" /\ active={owner} /\ active'={}
         /\ UNCHANGED <<phase,owner,hops,history,truth,inbox,staged,retried>>
Export == /\ phase="export" /\ active={}
          /\ phase'="import" /\ inbox'=history[owner]
          /\ UNCHANGED <<owner,active,hops,history,truth,staged,retried>>
TailOrEmpty(s) == IF Len(s)=0 THEN s ELSE Tail(s)
Stage == /\ phase="import" /\ ~staged /\ staged'=TRUE
         /\ history'=[history EXCEPT ![Dst]=IF Fault="truncate" THEN TailOrEmpty(inbox) ELSE inbox]
         /\ UNCHANGED <<owner,active,phase,hops,truth,inbox,retried>>
Publish == /\ phase="import" /\ staged /\ owner'=Dst /\ hops'=hops+1
           /\ inbox' = <<>> /\ phase'="activate" /\ staged'=FALSE
           /\ UNCHANGED <<active,history,truth,retried>>
Activate == /\ phase="activate" /\ active={}
            /\ active'=IF Fault="dual" THEN Cells ELSE {owner}
            /\ UNCHANGED <<owner,phase,hops,history,truth,inbox,staged,retried>>
Finish == /\ phase="activate" /\ owner \in active /\ phase'="idle"
          /\ UNCHANGED <<owner,active,hops,history,truth,inbox,staged,retried>>
Retry == /\ ((phase="export" /\ active={}) \/ (phase="import" /\ staged)
              \/ (phase="activate" /\ owner \in active))
         /\ phase \notin retried /\ retried'=retried \cup {phase}
         /\ UNCHANGED <<active,owner,phase,hops,history,truth,inbox,staged>>
Next == (\E c \in Cells: Write(c)) \/ Schedule \/ Fence \/ Export \/ Stage
        \/ Publish \/ Activate \/ Finish \/ Retry \/ UNCHANGED vars
Exclusive == active \subseteq {owner}
Complete == history[owner]=truth /\ (phase="idle" => active={owner})
=============================================================================
