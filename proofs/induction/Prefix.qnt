// One distinguished stream in a shared lane.
// Integers count this stream's entries only. They are not shard offsets.
// Other streams can advance the lane without changing any of these counts.
// A projection increments once per event. External writes, releases and
// checkpoint advances are separate. All events are required, no deletion.
// This is a serial path. An external write whose Ack is lost can repeat.
module Prefix {
  var produced: int
  var scanned: int
  var parked: int       // zero, or first outstanding stream version
  var receipt: int      // application DB, highest contiguous version
  var total: int        // observed additive value in that DB
  var settled: int      // observer: highest version actually acknowledged

  action init = all {
    produced' = 0, scanned' = 0, parked' = 0,
    receipt' = 0, total' = 0, settled' = 0
  }

  val frontVersion = if (parked == 0) scanned + 1 else parked
  val passed = if (parked == 0) scanned else parked - 1
  action keepLane = all { scanned' = scanned, parked' = parked, settled' = settled }
  action keepView = all { receipt' = receipt, total' = total }

  action enqueue = all { produced' = produced + 1, keepLane, keepView }

  // On first failure, crossing the event and parking it must be atomic.
  // Subsequent entries of the stream may be scanned but not applied.
  action advance(forgot) = all {
    scanned < produced, scanned' = scanned + 1,
    parked' = (if (parked == 0 and not(forgot)) scanned + 1 else parked),
    produced' = produced, settled' = settled, keepView
  }

  action project(duplicate) = all {
    frontVersion <= produced, receipt' = frontVersion,
    total' = (if (duplicate or receipt < frontVersion) total + 1 else total),
    keepLane, produced' = produced
  }

  action ack = all {
    frontVersion <= receipt, settled' = frontVersion,
    scanned' = (if (parked == 0) frontVersion else scanned),
    parked' = (if (frontVersion >= scanned) 0 else frontVersion + 1),
    produced' = produced, keepView
  }

  action step = any { enqueue, advance(false), project(false), ack }
  action stepFaultLostPark = any { enqueue, advance(true), project(false), ack }
  action stepFaultDuplicate = any { enqueue, advance(false), project(true), ack }

  // A reported prefix means every version through it was actually settled.
  // total cannot grow on delivery retries.
  val safety = and {
    passed == settled, passed <= receipt, receipt <= produced, total == receipt
  }

  val inductive = and {
    produced.in(Int), scanned.in(Int), parked.in(Int),
    receipt.in(Int), total.in(Int), settled.in(Int),
    produced >= 0, scanned >= 0, scanned <= produced, settled >= 0,
    settled <= receipt, receipt <= settled + 1, receipt <= produced,
    total == receipt,
    or {
      and { parked == 0, settled == scanned },
      and { parked == settled + 1, parked <= scanned }
    }
  }
}
