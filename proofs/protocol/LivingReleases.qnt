// Processes of two releases run. Only the new one knows the event Y. A process
// records in the Cell what its release knows, and renews that all the time. The Cell
// forgets a process that has been silent for long.
//
// An old process refuses a command that depends on Y. It then reads the records. If no
// process that knows Y has one, it says that nobody can decide the command, and the
// client does not look for another process. This must not be said while a process that
// knows Y is at work. A check before a deployment reads the records too. It lets a
// release store Y only if every process at work knows Y.
//
// So a process records itself before it does anything that others can see. One that was
// silent for so long that its record may be gone does so again. The records are read
// after the refusal, because the process that stored Y can have come after an earlier
// read.
//
// A process whose record cannot be written goes on in the implementation. A client can
// then give up too early. The model leaves this out.
module LivingReleases {
  pure val fault = "normal"
  pure val processes = Set("old", "new1", "new2")
  pure val knowing = Set("new1", "new2")

  // off, up (it has done nothing yet), working, or silent (it is paused).
  var phase: str -> str
  // Whether the process takes its record for one that is there.
  var sure: str -> bool
  var recorded: Set[str]
  var stored: bool
  // The refused command: none, refused, or done.
  var command: str
  // What the last read of the records showed, or that there was none.
  var known: { read: bool, someone: bool }
  // History for the invariants. No step reads it to decide anything. able are the
  // processes that know Y and were at work since the command was refused.
  var able: Set[str]
  var lost: bool
  var early: bool

  action init = all {
    phase' = processes.mapBy(_ => "off"), sure' = processes.mapBy(_ => false), recorded' = Set(),
    stored' = false, command' = "none", known' = { read: false, someone: false }, able' = Set(), lost' = false, early' = false,
  }

  action keepRecords = all { sure' = sure, recorded' = recorded }
  action keepCommand = all { stored' = stored, command' = command, known' = known, able' = able, lost' = lost, early' = early }

  action start(p: str): bool = all {
    phase.get(p) == "off", phase' = phase.set(p, "up"), sure' = sure.set(p, false), recorded' = recorded, keepCommand,
  }
  // It is the same step when the process renews its record.
  action record(p: str): bool = all {
    Set("up", "working").contains(phase.get(p)), recorded' = recorded.union(Set(p)), sure' = sure.set(p, true),
    phase' = phase, keepCommand,
  }
  action work(p: str): bool = all {
    phase.get(p) == "up", sure.get(p) or fault == "unrecorded", phase' = phase.set(p, "working"), keepRecords, keepCommand,
  }
  action store(p: str): bool = all {
    knowing.contains(p), phase.get(p) == "working", stored' = true,
    phase' = phase, keepRecords, command' = command, known' = known, able' = able, lost' = lost, early' = early,
  }
  action pause(p: str): bool = all {
    phase.get(p) == "working", phase' = phase.set(p, "silent"), keepRecords,
    stored' = stored, command' = command, known' = known, able' = able.exclude(Set(p)), lost' = lost, early' = early,
  }
  // It knows how long ago it has renewed its record.
  action resume(p: str): bool = all {
    phase.get(p) == "silent", phase' = phase.set(p, if (fault == "revived") "working" else "up"),
    sure' = sure.set(p, false), recorded' = recorded, keepCommand,
  }
  action forget(p: str): bool = all {
    recorded.contains(p), Set("off", "silent").contains(phase.get(p)),
    recorded' = recorded.exclude(Set(p)), sure' = sure, phase' = phase, keepCommand,
  }
  // A process that stops removes its record. One that crashes leaves it.
  action stop(p: str, crash: bool): bool = all {
    phase.get(p) != "off", phase' = phase.set(p, "off"), sure' = sure.set(p, false),
    recorded' = if (crash) recorded else recorded.exclude(Set(p)),
    stored' = stored, command' = command, known' = known, able' = able.exclude(Set(p)), lost' = lost, early' = early,
  }

  action refuse = all {
    stored, command == "none", phase.get("old") == "working", command' = "refused",
    known' = if (fault == "cached") known else { read: false, someone: false },
    able' = knowing.filter(p => phase.get(p) == "working"),
    stored' = stored, lost' = lost, early' = early, phase' = phase, keepRecords,
  }
  action read = all {
    phase.get("old") == "working", command != "done", command == "refused" or fault == "cached",
    known' = { read: true, someone: recorded.intersect(knowing) != Set() },
    stored' = stored, command' = command, able' = able, lost' = lost, early' = early, phase' = phase, keepRecords,
  }
  action answer = all {
    command == "refused", known.read, command' = "done", able' = Set(),
    lost' = (lost or (not(known.someone) and able != Set())),
    stored' = stored, known' = known, early' = early, phase' = phase, keepRecords,
  }

  action check = all {
    recorded.subseteq(knowing) or fault == "unchecked",
    early' = (early or phase.get("old") == "working"),
    able' = able, lost' = lost, stored' = stored, command' = command, known' = known, phase' = phase, keepRecords,
  }

  action step = any {
    refuse, read, answer, check,
    { nondet p = processes.oneOf() any {
      start(p), record(p), work(p), store(p), pause(p), resume(p), forget(p),
      { nondet crash = Set(true, false).oneOf() stop(p, crash) },
    } },
    all { phase' = phase, keepRecords, keepCommand },
  }

  // A client does not give up while a process at work can decide its command.
  val found = not(lost)
  // A release does not store Y while a process at work does not know it.
  val checked = not(early)
  val safety = found and checked
}
