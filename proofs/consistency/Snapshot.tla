---------------------------- MODULE Snapshot ----------------------------
EXTENDS Naturals, Sequences
CONSTANTS Limit, SkipOne
VARIABLES history, full, cut, saved, cursor, restored, replay
vars == <<history, full, cut, saved, cursor, restored, replay>>

Events == {"add", "double", "clear"}
Apply(x,e) == CASE e = "add" -> x + 1
                [] e = "double" -> 2 * x
                [] e = "clear" -> 0

Init == /\ history = <<>> /\ full = 0 /\ cut = 0 /\ saved = 0
        /\ cursor = 0 /\ restored = 0 /\ replay = FALSE

Write == /\ ~replay /\ Len(history) < Limit
          /\ \E e \in Events :
                /\ history' = Append(history,e)
                /\ full' = Apply(full,e)
          /\ UNCHANGED <<cut,saved,cursor,restored,replay>>

Save == /\ ~replay /\ cut < Len(history)
        /\ cut' = Len(history) /\ saved' = full
        /\ UNCHANGED <<history,full,cursor,restored,replay>>

Load == /\ ~replay /\ replay' = TRUE /\ restored' = saved
        /\ cursor' = IF SkipOne /\ cut < Len(history) THEN cut + 1 ELSE cut
        /\ UNCHANGED <<history,full,cut,saved>>

Step == /\ replay /\ cursor < Len(history)
        /\ restored' = Apply(restored,history[cursor+1])
        /\ cursor' = cursor + 1
        /\ UNCHANGED <<history,full,cut,saved,replay>>

Next == Write \/ Save \/ Load \/ Step
        \/ (replay /\ cursor = Len(history) /\ UNCHANGED vars)
Equivalent == (replay /\ cursor = Len(history)) => restored = full
=============================================================================
