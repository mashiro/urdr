-- The tables of urdr's default adapter (store/sql) on PostgreSQL.
-- Times are Unix microseconds, and names, ids and keys compare byte by
-- byte (COLLATE "C").

CREATE TABLE IF NOT EXISTS urdr_events (
    position bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- The event's place in the order readers read, which the sequencer
    -- gives it once its transaction has committed; NULL until then.
    seq bigint UNIQUE,
    stream_type text COLLATE "C" NOT NULL,
    stream_id text COLLATE "C" NOT NULL,
    version bigint NOT NULL,
    -- The stream's id on its first event, NULL on the others, as the
    -- default adapter's tables have it everywhere, for listing the
    -- streams of a type.
    first_id text COLLATE "C" GENERATED ALWAYS AS (CASE WHEN version = 1 THEN stream_id END) STORED,
    -- The event union's case, for reading the table by hand.
    event text NOT NULL,
    data bytea NOT NULL,
    recorded_at bigint NOT NULL,
    -- The W3C traceparent of the command that appended the event.
    trace_context text NOT NULL DEFAULT '',
    -- Where the event came from: the command message's full name, the
    -- command's run, the event whose reaction sent the command (0 for a
    -- request), the correlation id, and who acted.
    command text NOT NULL DEFAULT '',
    run_id text NOT NULL DEFAULT '',
    caused_by bigint NOT NULL DEFAULT 0,
    correlation_id text NOT NULL DEFAULT '',
    actor text NOT NULL DEFAULT '',
    CONSTRAINT urdr_events_stream_version UNIQUE (stream_type, stream_id, version)
);

-- A row for each stream, its first event, for listing the streams of a
-- type.
CREATE INDEX IF NOT EXISTS urdr_events_streams ON urdr_events (stream_type, first_id) WHERE first_id IS NOT NULL;

-- The sequencer's one row: the last seq given, the position at or below
-- which every event has a seq (low), and the position at or below which
-- no transaction can still commit an event (safe).
CREATE TABLE IF NOT EXISTS urdr_log (
    id integer PRIMARY KEY,
    seq bigint NOT NULL,
    low bigint NOT NULL,
    safe bigint NOT NULL
);

-- The barrier's generations: a transaction that appends holds the latest
-- row FOR SHARE. A gated row tells it to wait for urdr_gate's row.
CREATE TABLE IF NOT EXISTS urdr_barrier (
    gen bigint PRIMARY KEY,
    gated boolean NOT NULL
);

-- One row, held FOR UPDATE by what adds a generation to the barrier.
CREATE TABLE IF NOT EXISTS urdr_gate (
    id integer PRIMARY KEY
);

-- One row, counting the changes that resume a stopped projection, and
-- the reactors paused and resumed, for the processes' polls.
CREATE TABLE IF NOT EXISTS urdr_resumes (
    id integer PRIMARY KEY,
    n bigint NOT NULL
);

CREATE TABLE IF NOT EXISTS urdr_commands (
    command_key text COLLATE "C" PRIMARY KEY,
    stream_type text NOT NULL,
    stream_id text NOT NULL,
    command text NOT NULL,
    version bigint NOT NULL,
    position bigint NOT NULL,
    -- Binary google.rpc.Status for a rejection; NULL for success.
    rejection bytea,
    -- The streams after the first, as [{"type", "id", "version"}].
    others text NOT NULL,
    recorded_at bigint NOT NULL
);

CREATE INDEX IF NOT EXISTS urdr_commands_recorded_at ON urdr_commands (recorded_at);

-- The seq, and the position, of the last event each projection or reactor
-- partition passed.
CREATE TABLE IF NOT EXISTS urdr_projections (
    name text COLLATE "C" PRIMARY KEY,
    seq bigint NOT NULL,
    position bigint NOT NULL
);

-- The version of each projection's tables (WithVersion, and the digest of
-- its WithSchema), recorded when they were created.
CREATE TABLE IF NOT EXISTS urdr_projection_versions (
    name text COLLATE "C" PRIMARY KEY,
    version bigint NOT NULL,
    digest text NOT NULL
);

-- The names each reactor last recorded its positions under (its own, or
-- its partitions'), as a JSON array, so that repartitioning knows where it
-- was; NULL when none are recorded yet.
CREATE TABLE IF NOT EXISTS urdr_reactors (
    name text COLLATE "C" PRIMARY KEY,
    partitions text
);

-- The reactors an operator paused: while a reactor's name is here, none
-- of its partitions begins a reaction. paused_at is in Unix microseconds.
CREATE TABLE IF NOT EXISTS urdr_paused (
    name text COLLATE "C" PRIMARY KEY,
    paused_at bigint NOT NULL
);

CREATE TABLE IF NOT EXISTS urdr_skipped (
    name text COLLATE "C" NOT NULL,
    position bigint NOT NULL,
    error text NOT NULL,
    recorded_at bigint NOT NULL,
    PRIMARY KEY (name, position)
);

-- The steps of reactions that are done (urdr.Step): what each returned,
-- for the reaction to go on after it when it runs again for the event.
-- The rows of an event are deleted when its reaction has succeeded. recorded_at is in Unix microseconds.
CREATE TABLE IF NOT EXISTS urdr_steps (
    -- The reactor's name, whatever its partitions.
    reactor text COLLATE "C" NOT NULL,
    -- The position of the event reacted to.
    position bigint NOT NULL,
    name text COLLATE "C" NOT NULL,
    -- The full name of the result's message and the result in binary
    -- protobuf; both empty for a step with no result.
    type text NOT NULL,
    data bytea NOT NULL,
    recorded_at bigint NOT NULL,
    PRIMARY KEY (reactor, position, name)
);

-- Deleting a stream deletes the steps of its events by their positions.
CREATE INDEX IF NOT EXISTS urdr_steps_position ON urdr_steps (position);

-- What a projection or reactor partition fails on: an event it stopped
-- on (until resumed), or one it retries. Recording a position at or past
-- the event forgets it.
CREATE TABLE IF NOT EXISTS urdr_failures (
    name text COLLATE "C" PRIMARY KEY,
    -- The event's position, or 0 when it is not known.
    position bigint NOT NULL,
    error text NOT NULL,
    stopped boolean NOT NULL,
    -- When it began failing at the position, and when it was last reported.
    since bigint NOT NULL,
    updated_at bigint NOT NULL
);

-- What the applications registered, a row for each version of each item:
-- Run records them, and a console reading the database shows them.
CREATE TABLE IF NOT EXISTS urdr_registry (
    -- stream, union, projection, reactor or command.
    kind text COLLATE "C" NOT NULL,
    -- The item's name, or the union's or command's full name.
    name text COLLATE "C" NOT NULL,
    -- The SHA-256 of data, in hex.
    digest text COLLATE "C" NOT NULL,
    -- The urdr.v1 message describing it, in binary protobuf.
    data bytea NOT NULL,
    -- urdr's version in the application that last recorded it.
    version text NOT NULL,
    first_seen_at bigint NOT NULL,
    last_seen_at bigint NOT NULL,
    PRIMARY KEY (kind, name, digest)
);

-- Work requested of the processes running the application (rebuilding a
-- projection, retrying a skipped event): the process that runs the named
-- projection or reactor claims and runs it.
CREATE TABLE IF NOT EXISTS urdr_requests (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- rebuild or retry; resume, skip_failed, pause or unschedule, done when
    -- made.
    kind text NOT NULL,
    -- The projection's or reactor's name, or the key of the command
    -- unscheduled.
    name text COLLATE "C" NOT NULL,
    -- The event to retry, or the one the projection had stopped on.
    position bigint NOT NULL DEFAULT 0,
    actor text NOT NULL DEFAULT '',
    requested_at bigint NOT NULL,
    -- Until when the process running it claimed it.
    claimed_until bigint,
    -- How many times a process claimed it.
    claims integer NOT NULL DEFAULT 0,
    finished_at bigint,
    canceled boolean NOT NULL DEFAULT false,
    -- Why it failed; NULL when it succeeded or has not finished.
    error text
);

CREATE INDEX IF NOT EXISTS urdr_requests_pending ON urdr_requests (id) WHERE finished_at IS NULL;

CREATE TABLE IF NOT EXISTS urdr_schedule (
    command_key text COLLATE "C" PRIMARY KEY,
    command text NOT NULL,
    data bytea NOT NULL,
    due_at bigint NOT NULL,
    -- How many times the command was put off after failing, and until
    -- when it is put off or claimed.
    attempts integer NOT NULL DEFAULT 0,
    retry_at bigint,
    -- The W3C traceparent of the reaction that scheduled the command.
    trace_context text NOT NULL DEFAULT '',
    -- What the command carries on to its events.
    caused_by bigint NOT NULL DEFAULT 0,
    correlation_id text NOT NULL DEFAULT '',
    actor text NOT NULL DEFAULT '',
    -- The reactor's timer the command is scheduled under; NULL for one a
    -- request scheduled.
    timer text COLLATE "C" UNIQUE
);

CREATE INDEX IF NOT EXISTS urdr_schedule_next ON urdr_schedule ((coalesce(retry_at, due_at)));

-- The last change to each reactor's timer: the seq and position of the
-- event whose reaction made it. A change from that event or one read
-- before it is ignored, so that reacting to an event again does not undo
-- a later one.
CREATE TABLE IF NOT EXISTS urdr_timers (
    timer text COLLATE "C" PRIMARY KEY,
    seq bigint NOT NULL,
    position bigint NOT NULL
);

CREATE TABLE IF NOT EXISTS urdr_snapshots (
    stream_type text COLLATE "C" NOT NULL,
    stream_id text COLLATE "C" NOT NULL,
    -- The state type's version the snapshot was written for.
    state_version text COLLATE "C" NOT NULL,
    version bigint NOT NULL,
    data bytea NOT NULL,
    PRIMARY KEY (stream_type, stream_id, state_version)
);

CREATE TABLE IF NOT EXISTS urdr_deleted (
    stream_type text COLLATE "C" NOT NULL,
    stream_id text COLLATE "C" NOT NULL,
    deleted_at bigint NOT NULL,
    PRIMARY KEY (stream_type, stream_id)
);

-- Where deleted events were in the order, so that a subscriber or Await can
-- still name them.
CREATE TABLE IF NOT EXISTS urdr_gone (
    position bigint PRIMARY KEY,
    seq bigint NOT NULL
);
