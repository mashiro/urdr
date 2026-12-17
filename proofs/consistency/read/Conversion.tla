--------------------------- MODULE Conversion ---------------------------
EXTENDS Naturals
CONSTANTS Factor, ReuseDecoded
VARIABLES phase, decoded, cold, warm, direct
vars == <<phase, decoded, cold, warm, direct>>
Upcast(x) == x*Factor
Init == /\ phase=0 /\ decoded=0 /\ cold=0 /\ warm=0 /\ direct=0
CommandRead == /\ phase=0 /\ phase'=1
               /\ decoded'=Upcast(1) /\ cold'=Upcast(1)
               /\ UNCHANGED <<warm,direct>>
CacheHit == /\ phase=1 /\ phase'=2 /\ warm'=Upcast(IF ReuseDecoded THEN decoded ELSE 1)
            /\ UNCHANGED <<decoded,cold,direct>>
EvictAndRead == /\ phase=2 /\ phase'=3 /\ direct'=Upcast(1)
                /\ UNCHANGED <<decoded,cold,warm>>
Next == CommandRead \/ CacheHit \/ EvictAndRead \/ (phase=3 /\ UNCHANGED vars)
SameVersion == phase=3 => (warm=cold /\ warm=direct)
=========================================================================
