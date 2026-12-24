----------------------------- MODULE Tokens -----------------------------
\* A shard holds what two commands wrote. The first appended events 1 and 2
\* to stream 0. The second appended event 3 to stream 0 and event 4 to stream
\* 1. One subscriber reads the log from its beginning. A copy starts from it,
\* or from the end of the log between two commands. A token names the first and
\* the last event of a command on each stream. Within a stream, positions and
\* versions have one order, so the model uses event numbers for both.
EXTENDS Naturals
CONSTANT Fault
VARIABLES ack, parked, handled, started, start, inherited, gets
vars == <<ack,parked,handled,started,start,inherited,gets>>
Subs == {"source","copy"}
Events == 1..4
Streams == 0..1
Stream(e) == IF e=4 THEN 1 ELSE 0
Commands == {<<[first |-> 1, last |-> 2]>>,
             <<[first |-> 3, last |-> 3], [first |-> 4, last |-> 4]>>}
Written(c) == UNION {c[i].first..c[i].last : i \in DOMAIN c}
None == [s \in Streams |-> 0]
Init == /\ ack=[b \in Subs |-> 0] /\ parked=[b \in Subs |-> None]
        /\ handled=[b \in Subs |-> {}] /\ started=FALSE
        /\ start=0 /\ inherited=None /\ gets={}
Running(b) == b="source" \/ started
\* Parking.tla covers how grants interleave. Here one step handles an event
\* and acknowledges it, or parks its stream.
Pass(b) ==
 LET e == ack[b]+1
     s == Stream(e) IN
 /\ Running(b) /\ ack[b]<4 /\ ack'=[ack EXCEPT ![b]=e]
 /\ \/ /\ parked[b][s]=0 /\ handled'=[handled EXCEPT ![b]=@ \cup {e}] /\ UNCHANGED parked
    \/ /\ parked[b][s]=0 /\ parked'=[parked EXCEPT ![b][s]=e] /\ UNCHANGED handled
    \/ /\ parked[b][s]#0 /\ UNCHANGED <<parked,handled>>
 /\ UNCHANGED <<started,start,inherited,gets>>
Retry(b,s) ==
 LET e == parked[b][s]
     rest == {d \in (e+1)..ack[b] : Stream(d)=s}
     next == IF rest={} THEN 0 ELSE CHOOSE d \in rest : \A o \in rest : d<=o IN
 /\ Running(b) /\ e#0
 /\ handled'=[handled EXCEPT ![b]=@ \cup {e}]
 /\ parked'=[parked EXCEPT ![b][s]=next]
 /\ inherited'=IF Fault="forget" /\ b="copy" /\ next=0 THEN [inherited EXCEPT ![s]=0] ELSE inherited
 /\ UNCHANGED <<ack,started,start,gets>>
\* One transaction reads the source's lane and creates the copy's.
Begin(at,held) ==
 /\ ~started /\ started'=TRUE
 /\ start'=IF Fault="start" THEN 0 ELSE at
 /\ ack'=[ack EXCEPT !["copy"]=at] /\ parked'=[parked EXCEPT !["copy"]=held]
 /\ inherited'=held
 /\ gets'={e \in Events : e>at \/ (held[Stream(e)]#0 /\ e>=held[Stream(e)])}
 /\ UNCHANGED handled
Next == \/ \E b \in Subs : Pass(b) \/ \E s \in Streams : Retry(b,s)
        \/ Begin(ack["source"],parked["source"])
        \/ \E at \in {0,2,4} : Begin(at,None)
        \/ UNCHANGED vars
\* The status of one range for the copy.
One(r) ==
 LET s == Stream(r.first)
     from == IF Fault="last" THEN r.last ELSE r.first IN
 IF ~started THEN "waiting"
 ELSE IF from<=start /\ (inherited[s]=0 \/ from<inherited[s]) THEN "outOfRange"
 ELSE IF r.last>ack["copy"] THEN "waiting"
 ELSE IF parked["copy"][s]#0 /\ parked["copy"][s]<=r.last /\ Fault#"parked" THEN "waiting"
 ELSE "passed"
Status(c) ==
 LET all == {One(c[i]) : i \in IF Fault="side" THEN {1} ELSE DOMAIN c} IN
 IF "outOfRange" \in all THEN "outOfRange" ELSE IF "waiting" \in all THEN "waiting" ELSE "passed"
\* A wait ends only once the copy has handled everything the command wrote.
Covered == \A c \in Commands : Status(c)="passed" => Written(c) \subseteq handled["copy"]
\* The copy refuses a wait exactly when it never gets a part of the command.
InRange == started => \A c \in Commands : Status(c)="outOfRange" <=> ~(Written(c) \subseteq gets)
\* A copy that has caught up leaves no wait behind.
Settled == (started /\ ack["copy"]=4 /\ parked["copy"]=None) => \A c \in Commands : Status(c)#"waiting"
=============================================================================
