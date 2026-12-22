-------------------------- MODULE Checkpoint --------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLES mask, ack, handled, pending, restarts
vars == <<mask,ack,handled,pending,restarts>>
Init == /\ mask \in SUBSET (1..4) /\ ack=0 /\ handled={} /\ pending=FALSE /\ restarts=0
Handle == /\ ~pending /\ ack<4 /\ pending'=TRUE
          /\ handled'=IF ack+1 \in mask THEN handled \cup {ack+1} ELSE handled
          /\ UNCHANGED <<mask,ack,restarts>>
Save == /\ ack<4 /\ (pending \/ Fault="early")
        /\ ack'=ack+1 /\ pending'=FALSE /\ UNCHANGED <<mask,handled,restarts>>
Restart == /\ restarts<2 /\ restarts'=restarts+1 /\ pending'=FALSE
           /\ UNCHANGED <<mask,ack,handled>>
Next == Handle \/ Save \/ Restart \/ UNCHANGED vars
Processed == (mask \cap (1..ack)) \subseteq handled
=============================================================================
