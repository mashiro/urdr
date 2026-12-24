---------------------------- MODULE Grants ----------------------------
\* One subscriber on one shard with three events. Tickets are grants in the
\* order they are issued. A handler keeps running after it lost its grant.
EXTENDS Naturals
CONSTANT Fault
VARIABLES ack, last, leased, revoked, paused, version, ticket, handled, valid
vars == <<ack,last,leased,revoked,paused,version,ticket,handled,valid>>
Events == 1..3
Tickets == 1..3
Unused == [done |-> 0, end |-> 0, version |-> 0]
Init == /\ ack=0 /\ last=0 /\ leased=FALSE /\ revoked=FALSE /\ paused=FALSE
        /\ version=1 /\ ticket=[i \in Tickets |-> Unused] /\ handled={} /\ valid=TRUE
Grant(matches) ==
 /\ (matches \/ Fault="contract")
 /\ ~leased /\ ack<3 /\ last<3 /\ (~paused \/ Fault="pause")
 /\ \E end \in (ack+1)..3:
      ticket'=[ticket EXCEPT ![last+1]=[done |-> ack, end |-> end, version |-> version]]
 /\ last'=last+1 /\ leased'=TRUE /\ revoked'=FALSE
 /\ valid'=(valid /\ ~paused /\ matches)
 /\ UNCHANGED <<ack,paused,version,handled>>
Handle(i) ==
 /\ i<=last /\ ticket[i].done<ticket[i].end
 /\ ticket'=[ticket EXCEPT ![i].done=@+1]
 /\ handled'=handled \cup {ticket[i].done+1}
 /\ UNCHANGED <<ack,last,leased,revoked,paused,version,valid>>
Expire == /\ leased /\ leased'=FALSE
          /\ UNCHANGED <<ack,last,revoked,paused,version,ticket,handled,valid>>
\* A handler acknowledges its whole grant or the prefix it finished. A pause
\* does not take the grant away.
Ack(i) ==
 LET current == leased /\ i=last /\ ~revoked IN
 /\ i<=last /\ (current \/ Fault="late")
 /\ \E through \in Events:
      /\ through<=(IF Fault="early" THEN ticket[i].end ELSE ticket[i].done)
      /\ through>ack \/ Fault="late"
      /\ valid'=(valid /\ through>ack /\ ticket[i].version=version)
      /\ ack'=through
 /\ leased'=FALSE
 /\ UNCHANGED <<last,revoked,paused,version,ticket,handled>>
Pause == /\ paused'=~paused
         /\ UNCHANGED <<ack,last,leased,revoked,version,ticket,handled,valid>>
\* A newer release takes the subscriber over. It revokes the grant and lets
\* the lease run out, so that the old handler has time to stop.
Release == /\ version=1 /\ version'=2 /\ revoked'=(leased /\ Fault#"release")
           /\ UNCHANGED <<ack,last,leased,paused,ticket,handled,valid>>
Next == (\E matches \in BOOLEAN: Grant(matches)) \/ Expire \/ Pause \/ Release
     \/ (\E i \in Tickets: Handle(i) \/ Ack(i)) \/ UNCHANGED vars
\* No acknowledged event is left unhandled.
Covered == 1..ack \subseteq handled
\* No grant is issued in a pause or to a mismatched worker. An acknowledgement moves forward and comes
\* from the version in charge.
Fenced == valid
=============================================================================
