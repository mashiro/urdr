CREATE TABLE IF NOT EXISTS urdr_events (
    -- Positions are in commit order: every write transaction begins
    -- IMMEDIATE, so they do not overlap.
    position INTEGER PRIMARY KEY AUTOINCREMENT,
    stream_type TEXT NOT NULL,
    stream_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    -- The event union's case, for reading the table by hand.
    event TEXT NOT NULL,
    data BLOB NOT NULL,
    -- Unix microseconds.
    recorded_at INTEGER NOT NULL,
    trace_context TEXT NOT NULL DEFAULT '',
    command TEXT NOT NULL DEFAULT '',
    run_id TEXT NOT NULL DEFAULT '',
    caused_by INTEGER NOT NULL DEFAULT 0,
    correlation_id TEXT NOT NULL DEFAULT '',
    actor TEXT NOT NULL DEFAULT '',
    UNIQUE (stream_type, stream_id, version)
);

-- A row for each stream, its first event, for listing the streams of a
-- type.
CREATE INDEX IF NOT EXISTS urdr_events_streams ON urdr_events (stream_type, stream_id) WHERE version = 1;

CREATE TABLE IF NOT EXISTS urdr_commands (
    key TEXT PRIMARY KEY,
    stream_type TEXT NOT NULL,
    stream_id TEXT NOT NULL,
    command TEXT NOT NULL,
    version INTEGER NOT NULL,
    position INTEGER NOT NULL,
    -- Binary google.rpc.Status for a rejection; NULL for success.
    rejection BLOB,
    -- The streams after the first, as [{"type", "id", "version"}].
    others TEXT NOT NULL DEFAULT '[]',
    recorded_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS urdr_commands_recorded_at ON urdr_commands (recorded_at);

CREATE TABLE IF NOT EXISTS urdr_projections (
    name TEXT PRIMARY KEY,
    position INTEGER NOT NULL
);

-- The version of each projection's tables (WithVersion, and the digest of
-- its WithSchema), recorded when they were created.
CREATE TABLE IF NOT EXISTS urdr_projection_versions (
    name TEXT PRIMARY KEY,
    version INTEGER NOT NULL,
    digest TEXT NOT NULL
);

-- The names each reactor last recorded its positions under (its own, or
-- its partitions'), as a JSON array, so that repartitioning knows where it
-- was.
CREATE TABLE IF NOT EXISTS urdr_reactors (
    name TEXT PRIMARY KEY,
    partitions TEXT NOT NULL
);

-- The reactors an operator paused: while a reactor's name is here, none
-- of its partitions begins a reaction. paused_at is in Unix microseconds.
CREATE TABLE IF NOT EXISTS urdr_paused (
    name TEXT PRIMARY KEY,
    paused_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS urdr_skipped (
    name TEXT NOT NULL,
    position INTEGER NOT NULL,
    error TEXT NOT NULL,
    recorded_at INTEGER NOT NULL,
    PRIMARY KEY (name, position)
);

-- The steps of reactions that are done (urdr.Step): what each returned,
-- for the reaction to go on after it when it runs again for the event.
-- The rows of an event are deleted when its reaction has succeeded. recorded_at is in Unix microseconds.
CREATE TABLE IF NOT EXISTS urdr_steps (
    -- The reactor's name, whatever its partitions.
    reactor TEXT NOT NULL,
    -- The position of the event reacted to.
    position INTEGER NOT NULL,
    name TEXT NOT NULL,
    -- The full name of the result's message and the result in binary
    -- protobuf; both empty for a step with no result.
    type TEXT NOT NULL,
    data BLOB NOT NULL,
    recorded_at INTEGER NOT NULL,
    PRIMARY KEY (reactor, position, name)
);

-- Deleting a stream deletes the steps of its events by their positions.
CREATE INDEX IF NOT EXISTS urdr_steps_position ON urdr_steps (position);

-- What a projection or reactor partition fails on: an event it stopped
-- on (until resumed), or one it retries. Recording a position at or past
-- the event forgets it.
CREATE TABLE IF NOT EXISTS urdr_failures (
    name TEXT PRIMARY KEY,
    -- The event's position, or 0 when it is not known.
    position INTEGER NOT NULL,
    error TEXT NOT NULL,
    stopped INTEGER NOT NULL,
    -- Unix microseconds: when it began failing at the position, and when
    -- it was last reported.
    since INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

-- What the applications registered, a row for each version of each item:
-- Run records them, and a console reading the database shows them.
CREATE TABLE IF NOT EXISTS urdr_registry (
    -- stream, union, projection, reactor or command.
    kind TEXT NOT NULL,
    -- The item's name, or the union's or command's full name.
    name TEXT NOT NULL,
    -- The SHA-256 of data, in hex.
    digest TEXT NOT NULL,
    -- The urdr.v1 message describing it, in binary protobuf.
    data BLOB NOT NULL,
    -- urdr's version in the application that last recorded it.
    version TEXT NOT NULL,
    -- Unix microseconds.
    first_seen_at INTEGER NOT NULL,
    last_seen_at INTEGER NOT NULL,
    PRIMARY KEY (kind, name, digest)
);

-- Work requested of the processes running the application (rebuilding a
-- projection, retrying a skipped event): the process that runs the named
-- projection or reactor claims and runs it.
CREATE TABLE IF NOT EXISTS urdr_requests (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    -- rebuild or retry; resume, skip_failed, pause or unschedule, done when
    -- made.
    kind TEXT NOT NULL,
    -- The projection's or reactor's name, or the key of the command
    -- unscheduled.
    name TEXT NOT NULL,
    -- The event to retry, or the one the projection had stopped on.
    position INTEGER NOT NULL DEFAULT 0,
    actor TEXT NOT NULL DEFAULT '',
    -- Unix microseconds: when it was made, until when the process running
    -- it claimed it, and when it finished.
    requested_at INTEGER NOT NULL,
    claimed_until INTEGER,
    -- How many times a process claimed it.
    claims INTEGER NOT NULL DEFAULT 0,
    finished_at INTEGER,
    canceled INTEGER NOT NULL DEFAULT 0,
    -- Why it failed; NULL when it succeeded or has not finished.
    error TEXT
);

CREATE INDEX IF NOT EXISTS urdr_requests_pending ON urdr_requests (id) WHERE finished_at IS NULL;

CREATE TABLE IF NOT EXISTS urdr_schedule (
    key TEXT PRIMARY KEY,
    command TEXT NOT NULL,
    data BLOB NOT NULL,
    due_at INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    -- When it is due again after being put off or claimed, if it was.
    retry_at INTEGER,
    trace_context TEXT NOT NULL DEFAULT '',
    caused_by INTEGER NOT NULL DEFAULT 0,
    correlation_id TEXT NOT NULL DEFAULT '',
    actor TEXT NOT NULL DEFAULT '',
    -- The reactor's timer the command is scheduled under; NULL for one a
    -- request scheduled. Migrate adds it to an older table, so the index
    -- on it is made there.
    timer TEXT
);

CREATE INDEX IF NOT EXISTS urdr_schedule_next ON urdr_schedule (coalesce(retry_at, due_at));

-- The last change to each reactor's timer: the position of the event whose
-- reaction made it. A change from that event or an earlier one is ignored,
-- so that reacting to an event again does not undo a later one.
CREATE TABLE IF NOT EXISTS urdr_timers (
    timer TEXT PRIMARY KEY,
    position INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS urdr_snapshots (
    stream_type TEXT NOT NULL,
    stream_id TEXT NOT NULL,
    state_version TEXT NOT NULL,
    version INTEGER NOT NULL,
    data BLOB NOT NULL,
    PRIMARY KEY (stream_type, stream_id, state_version)
);

CREATE TABLE IF NOT EXISTS urdr_deleted (
    stream_type TEXT NOT NULL,
    stream_id TEXT NOT NULL,
    deleted_at INTEGER NOT NULL,
    PRIMARY KEY (stream_type, stream_id)
);
