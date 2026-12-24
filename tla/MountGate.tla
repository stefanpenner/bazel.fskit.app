------------------------------ MODULE MountGate ------------------------------
(* fskit/MountSupervisor.swift. Two callers share one claim: supervisor and  *)
(* the menu remount. The world can unmount at any time and set or clear the   *)
(* hold file. Backoff delays are not modeled: they only postpone a retry.     *)
VARIABLES mounted, held, sup, menu

vars == <<mounted, held, sup, menu>>

Init == mounted = TRUE /\ held = FALSE /\ sup = "idle" /\ menu = "idle"

Free == sup = "idle" /\ menu = "idle"

SupClaim  == Free /\ sup' = "claimed" /\ UNCHANGED <<mounted, held, menu>>
\* The probe answers the truth, or "unknown" when the mount list is unreadable.
SupDecide == /\ sup = "claimed"
             /\ \E known \in BOOLEAN :
                  sup' = IF known /\ ~mounted /\ ~held THEN "mounting" ELSE "idle"
             /\ UNCHANGED <<mounted, held, menu>>
SupMount  == /\ sup = "mounting"
             /\ sup' = "idle"
             /\ \E ok \in BOOLEAN : mounted' = (mounted \/ ok)
             /\ UNCHANGED <<held, menu>>
SupMountOk == /\ sup = "mounting" /\ sup' = "idle" /\ mounted' = TRUE
              /\ UNCHANGED <<held, menu>>

MenuClaim   == Free /\ menu' = "unmounting" /\ held' = FALSE /\ UNCHANGED <<mounted, sup>>
MenuUnmount == /\ menu = "unmounting" /\ menu' = "mounting" /\ mounted' = FALSE
               /\ UNCHANGED <<held, sup>>
MenuMount   == /\ menu = "mounting" /\ menu' = "idle"
               /\ \E ok \in BOOLEAN : mounted' = ok
               /\ UNCHANGED <<held, sup>>

Lose   == mounted' = FALSE /\ UNCHANGED <<held, sup, menu>>
Hold   == held' = TRUE /\ UNCHANGED <<mounted, sup, menu>>
Unhold == held' = FALSE /\ UNCHANGED <<mounted, sup, menu>>

Next == \/ SupClaim \/ SupDecide \/ SupMount
        \/ MenuClaim \/ MenuUnmount \/ MenuMount
        \/ Lose \/ Hold \/ Unhold

Spec == /\ Init /\ [][Next]_vars
        /\ SF_vars(SupClaim) /\ WF_vars(SupDecide) /\ WF_vars(SupMount)
        /\ SF_vars(SupDecide /\ sup' = "mounting") /\ SF_vars(SupMountOk)
        /\ WF_vars(MenuUnmount) /\ WF_vars(MenuMount)

OneCaller == ~(sup # "idle" /\ menu # "idle")
NoDoubleMount == sup = "mounting" => ~mounted

(* A lost mount with no hold comes back, unless it is held or mounted first. *)
Recovers == (~mounted /\ ~held) ~> (mounted \/ held)
=============================================================================
