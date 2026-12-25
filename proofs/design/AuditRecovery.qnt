// One restored FDB domain, two history pages on one shard,
// a healthy lane A and an already Halted lane B. The backup has a shorter
// log than the retained audit_cut. Its inherited deadline is in the future.
// An isolated restore starts with ordinary reads, delivery and writes shut.
// The Cell and one app DB must reject old authority before exposure.
//
// Abstract store/foundationdb/gateway.go (binding and Check) and stamped.go
// (Audit, auditShard, saveAuditCut, auditLanes and publishAudit). A full
// scan starts at zero. It does not lower a larger existing cut or deadline.
// An incremental scan with cut > restoredTail would fail, not prove the prefix.
// A full scan skips B. Lane B needs separate receipt reconciliation and
// repair or rebuild. Reopening a verified A does not require opening B.
//
// Assume immutable restored history in isolation, trustworthy evidence
// and fresh, nonreused epoch 2. Other restore obligations are already met.
// No wall-clock expiry, physical backup algorithm or liveness guarantee.
module AuditRecovery {
  pure val pages = Set(1, 2)
  pure val restoredTail = 2
  pure val fresh = 3
  pure val lanes = Set("A", "B")

  type Recovery = {
    fault: str, phase: str,
    layoutSource: str, sourceDomain: str, corruptPrefix: bool,
    cellEpoch: int, appEpoch: int, revoked: bool,
    cut: int, deadline: int, checked: Set[int],
    laneB: str, rebuilt: bool, serving: Set[str], oldWrite: bool
  }
  var a: Recovery

  // layout[store] must identify the expected source and the reverse owner key
  // must point back to the same domain. Neither record is inside the log.
  action start(f: str): bool = {
    nondet source = Set("shop", "other").oneOf()
    nondet domain = Set("store", "different").oneOf()
    nondet corrupt = Bool.oneOf()
    a' = {
      fault: f, phase: "Isolated",
      layoutSource: source, sourceDomain: domain, corruptPrefix: corrupt,
      cellEpoch: 1, appEpoch: 1, revoked: false,
      cut: 9, deadline: 10, checked: Set(),
      laneB: "Halted", rebuilt: false, serving: Set(), oldWrite: false
    }
  }
  action init = start("")
  // Treat installing the new epoch as sufficient to revoke old connections.
  action initFaultRevocation = start("revocation")
  // Install the new epoch only in the Cell, leaving app writes exposed.
  action initFaultApp = start("app")
  // Omit one of the two checks against records outside the domain.
  action initFaultSource = start("source")
  action initFaultBinding = start("binding")
  // Trust a successful full audit to overwrite larger inherited values.
  action initFaultDeadline = start("deadline")
  action initFaultCut = start("cut")
  // Scan only the last page, missing a possible historical corruption.
  action initFaultPrefix = start("prefix")
  // Treat success from Audit as covering the already Halted lane.
  action initFaultHalted = start("halted")
  // Clear the Halted flag after diagnosis alone, without a repair.
  action initFaultRepair = start("repair")
  // Accept an old, delayed operation under the new epoch.
  action initFaultOldWrite = start("write")

  val isolated = a.phase == "Isolated"
  action revoke = all { isolated, a' = a.with("revoked", true) }
  action installCell = all { isolated, a' = a.with("cellEpoch", 2) }
  action installApp = all { isolated, a' = a.with("appEpoch", 2) }

  // Check both stores plus invalidation of pre-restore access. Rotation
  // on only one side cannot grant ordinary service to either side.
  action confirmIsolation = all {
    isolated, a.revoked or a.fault == "revocation",
    a.cellEpoch == 2, a.appEpoch == 2 or a.fault == "app",
    a' = a.with("phase", "Fenced")
  }
  action verifyBinding = all {
    a.phase == "Fenced",
    a.layoutSource == "shop" or a.fault == "source",
    a.sourceDomain == "store" or a.fault == "binding",
    a' = a.with("phase", "Bound")
  }

  // Quarantine both external audit keys before scanning the frozen log.
  action quarantine = all {
    a.phase == "Bound",
    a' = { ...a, phase: "Scanning",
      cut: if (a.fault == "cut") a.cut else 0,
      deadline: if (a.fault == "deadline") a.deadline else 0 }
  }

  // A damaged first page halts the Cell. Report actual coverage rather
  // than inferring a successful scan from the final watermark.
  action scan = {
    val page = if (a.fault == "prefix" or a.checked.contains(1)) 2 else 1
    val damaged = page == 1 and a.corruptPrefix
    all {
      a.phase == "Scanning",
      a' = { ...a,
        phase: if (damaged) "Halted" else if (page == restoredTail) "Scanned" else "Scanning",
        checked: if (damaged) a.checked else a.checked.union(Set(page)) }
    }
  }

  // Monotone persistence is appropriate for normal renewals. An old,
  // too-large cut or deadline can survive even a successful full scan.
  // The healthy lane passes audit. The Halted lane has not been inspected.
  action publishAudit = all {
    a.phase == "Scanned",
    a' = { ...a, phase: "Audited",
      cut: if (a.cut > restoredTail) a.cut else restoredTail,
      deadline: if (a.deadline > fresh) a.deadline else fresh }
  }

  action reconcileB = all {
    a.phase == "Audited", a.laneB == "Halted",
    a' = a.with("laneB", "Diagnosed")
  }
  action repairB = all {
    a.phase == "Audited", a.laneB == "Diagnosed",
    a' = a.with("rebuilt", true)
  }
  action clearHaltB = all {
    a.phase == "Audited", a.laneB == "Diagnosed",
    a.rebuilt or a.fault == "repair",
    a' = a.with("laneB", "Ready")
  }

  action reopen(lane: str): bool = all {
    a.phase == "Audited",
    lane == "A" or a.laneB == "Ready" or a.fault == "halted",
    a' = a.with("serving", a.serving.union(Set(lane)))
  }

  // An operation admitted before access revocation may arrive late. It
  // still has the old epoch and must be checked at the write boundary.
  action delayedWrite = all {
    a.serving != Set(), a.cellEpoch == 1 or a.fault == "write",
    a' = a.with("oldWrite", true)
  }

  action step = any {
    revoke, installCell, installApp, confirmIsolation, verifyBinding,
    quarantine, scan, publishAudit, reconcileB, repairB, clearHaltB,
    reopen("A"), reopen("B"), delayedWrite, a' = a
  }

  // Any exposed scope needs fresh authority, both directions of binding,
  // full history coverage and audit metadata for this restored log only.
  val isolatedUntilSafe = (a.serving != Set()) implies and {
    a.revoked, a.cellEpoch == 2, a.appEpoch == 2,
    a.layoutSource == "shop", a.sourceDomain == "store",
    not(a.corruptPrefix), a.checked == pages, a.cut == restoredTail, a.deadline == fresh
  }
  // A normal audit returning successfully is insufficient for lane B.
  val repaired = a.serving.contains("B") implies (a.laneB == "Ready" and a.rebuilt)
  val safety = isolatedUntilSafe and repaired and not(a.oldWrite)
  val noWitness = a.serving != lanes
}
