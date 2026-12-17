------------------------------ MODULE Read ------------------------------
EXTENDS Naturals, Sequences
CONSTANT Limit, Skip
VARIABLES h, base, tip, request, mode, pos, value, path
vars == <<h, base, tip, request, mode, pos, value, path>>
Ops == {"add","double","clear"}
Apply(x,e) == CASE e="add" -> x+1 [] e="double" -> 2*x [] e="clear" -> 0
RECURSIVE Fold(_)
Fold(s) == IF Len(s)=0 THEN 0 ELSE Apply(Fold(SubSeq(s,1,Len(s)-1)),s[Len(s)])
Prefix(n) == Fold(SubSeq(h,1,n))
Target == IF request=0 \/ request>Len(h) THEN Len(h) ELSE request
Hit == mode="cache" /\ request>0 /\ base<=request /\ request<=tip
Eligible == base>0 /\ (request=0 \/ base<=request)
Route == CASE Hit -> "hit"
           [] mode="shared" -> "refresh"
           [] mode="off" -> "range"
           [] OTHER -> IF ~Eligible \/ mode="mismatch" THEN "missing"
                       ELSE IF mode="bad" THEN "fallback" ELSE "snapshot"
Start == CASE Route="refresh" -> tip
           [] Route \in {"hit","snapshot"} -> base
           [] OTHER -> 0
Before == IF request=0 THEN 0 ELSE request+1
More == IF path="hit" THEN pos-base < request-base
        ELSE IF path \in {"range","fallback","refresh"}
             THEN pos<Len(h) /\ (Before=0 \/ pos+1<Before)
             ELSE pos<Len(h) /\ (request=0 \/ pos+1<=request)
Init == /\ h \in UNION {[1..n -> Ops] : n \in 0..Limit}
        /\ base \in 0..Len(h)
        /\ mode \in {"ok","bad","mismatch","off","cache","shared"}
        /\ tip \in (IF mode \in {"cache","shared"} THEN base..Len(h) ELSE {base})
        /\ request \in (IF mode="shared" THEN {0} ELSE 0..(Len(h)+1))
        /\ path="init" /\ pos=0 /\ value=0
Load == /\ path="init" /\ path'=Route /\ value'=Prefix(Start)
        /\ pos'=IF Skip /\ Route="snapshot" /\ Start<Target THEN Start+1 ELSE Start
        /\ UNCHANGED <<h,base,tip,request,mode>>
Step == /\ path#"init" /\ More /\ pos'=pos+1 /\ value'=Apply(value,h[pos+1])
        /\ UNCHANGED <<h,base,tip,request,mode,path>>
Done == path#"init" /\ ~More
Next == Load \/ Step \/ (Done /\ UNCHANGED vars)
Correct == Done => /\ pos=Target /\ value=Prefix(Target)
                   /\ (request>pos)=(request>Len(h))
=============================================================================
