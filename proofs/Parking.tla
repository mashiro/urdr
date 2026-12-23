---------------------------- MODULE Parking ----------------------------
\* One subscriber on one shard with four events of two streams in turn. A
\* failed event parks its stream. The mark names its first unread event. The
\* shard goes on without the stream, and retries catch up with the checkpoint.
EXTENDS Naturals
CONSTANT Fault
VARIABLES ack, parked, shard, retry, handled, ordered
vars == <<ack,parked,shard,retry,handled,ordered>>
Events == 1..4
Streams == 0..1
Stream(e) == e % 2
Unparked == [s \in Streams |-> 0]
NoShard == [on |-> FALSE, done |-> 0, end |-> 0, marks |-> Unparked]
NoRetry == [on |-> FALSE, stream |-> 0, next |-> 0, end |-> 0]
Init == /\ ack=0 /\ parked=Unparked /\ shard=NoShard /\ retry=NoRetry
        /\ handled={} /\ ordered=TRUE
\* The lane has one grant at a time.
Free == ~shard.on /\ ~retry.on
Handled(e) ==
 /\ handled'=handled \cup {e}
 /\ ordered'=(ordered /\ \A d \in 1..(e-1): Stream(d)=Stream(e) => d \in handled)
GrantShard ==
 /\ Free \/ (Fault="overlap" /\ ~shard.on)
 /\ \E end \in (ack+1)..4: shard'=[on |-> TRUE, done |-> ack, end |-> end, marks |-> Unparked]
 /\ UNCHANGED <<ack,parked,retry,handled,ordered>>
\* The grant leaves parked streams out, and the worker the rest of a stream
\* that failed in it.
HandleShard ==
 LET e == shard.done+1
     s == Stream(e) IN
 /\ shard.on /\ shard.done<shard.end
 /\ IF (parked[s]#0 /\ Fault#"held") \/ shard.marks[s]#0
    THEN /\ shard'=[shard EXCEPT !.done=e] /\ UNCHANGED <<handled,ordered>>
    ELSE \/ /\ shard'=[shard EXCEPT !.done=e] /\ Handled(e)
         \/ /\ shard'=[shard EXCEPT !.done=e, !.marks[s]=e] /\ UNCHANGED <<handled,ordered>>
 /\ UNCHANGED <<ack,parked,retry>>
\* One transaction moves the checkpoint and writes the marks. A worker that
\* may not park acknowledges only the events before the failed one.
AckShard ==
 /\ shard.on /\ shard.done>ack /\ ack'=shard.done
 /\ parked'=[s \in Streams |-> IF shard.marks[s]#0 /\ Fault#"mark" THEN shard.marks[s] ELSE parked[s]]
 /\ shard'=NoShard /\ UNCHANGED <<retry,handled,ordered>>
GrantRetry(s) ==
 /\ Free /\ parked[s]#0
 /\ retry'=[on |-> TRUE, stream |-> s, next |-> parked[s], end |-> ack]
 /\ UNCHANGED <<ack,parked,shard,handled,ordered>>
HandleRetry ==
 /\ retry.on /\ retry.next<=retry.end /\ Handled(retry.next)
 /\ retry'=[retry EXCEPT !.next=@+2]
 /\ UNCHANGED <<ack,parked,shard>>
\* The rest stays parked after a failure or a partial retry.
AckRetry ==
 /\ retry.on
 /\ parked'=[parked EXCEPT ![retry.stream]=IF retry.next<=retry.end THEN retry.next ELSE 0]
 /\ retry'=NoRetry /\ UNCHANGED <<ack,shard,handled,ordered>>
\* A worker that lost its lease may have handled events. Its answer is refused.
Expire == /\ ~Free /\ shard'=NoShard /\ retry'=NoRetry
          /\ UNCHANGED <<ack,parked,handled,ordered>>
Next == GrantShard \/ HandleShard \/ AckShard \/ HandleRetry \/ AckRetry \/ Expire
     \/ (\E s \in Streams: GrantRetry(s)) \/ UNCHANGED vars
Passed(e) == e<=ack /\ (Fault="wait" \/ parked[Stream(e)]=0 \/ e<parked[Stream(e)])
\* A wait ends only once the event is handled.
Covered == \A e \in Events: Passed(e) => e \in handled
\* No event is handled before an earlier one of its stream.
Ordered == ordered
=============================================================================
