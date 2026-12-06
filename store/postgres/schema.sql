CREATE TABLE IF NOT EXISTS urdr_events (
    position bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- The appending transaction; readers order by it so an event whose
    -- transaction commits late is not passed over.
    tx_id xid8 NOT NULL DEFAULT pg_current_xact_id(),
    stream_type text NOT NULL,
    stream_id text NOT NULL,
    version bigint NOT NULL,
    -- The event union's case, for reading the table by hand.
    event text NOT NULL,
    data bytea NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT now(),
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

CREATE INDEX IF NOT EXISTS urdr_events_order ON urdr_events (tx_id, position);

-- A row for each stream, its first event, in the ids' byte order, for
-- listing the streams of a type.
CREATE INDEX IF NOT EXISTS urdr_events_streams ON urdr_events (stream_type, stream_id COLLATE "C") WHERE version = 1;

CREATE TABLE IF NOT EXISTS urdr_commands (
    key text PRIMARY KEY,
    stream_type text NOT NULL,
    stream_id text NOT NULL,
    command text NOT NULL,
    version bigint NOT NULL,
    position bigint NOT NULL,
    -- Binary google.rpc.Status for a rejection; NULL for success.
    rejection bytea,
    recorded_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS urdr_commands_recorded_at ON urdr_commands (recorded_at);

CREATE TABLE IF NOT EXISTS urdr_projections (
    name text PRIMARY KEY,
    tx_id xid8 NOT NULL,
    position bigint NOT NULL
);

-- The version of each projection's tables (WithVersion, and the digest of
-- its WithSchema), recorded when they were created.
CREATE TABLE IF NOT EXISTS urdr_projection_versions (
    name text PRIMARY KEY,
    version bigint NOT NULL,
    digest text NOT NULL
);

-- The names each reactor last recorded its positions under (its own, or
-- its partitions'), so that repartitioning knows where it was.
CREATE TABLE IF NOT EXISTS urdr_reactors (
    name text PRIMARY KEY,
    partitions text[] NOT NULL
);

-- The reactors an operator paused: while a reactor's name is here, none
-- of its partitions begins a reaction.
CREATE TABLE IF NOT EXISTS urdr_paused (
    name text PRIMARY KEY,
    paused_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS urdr_skipped (
    name text NOT NULL,
    position bigint NOT NULL,
    error text NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (name, position)
);

-- The steps of reactions that are done (urdr.Step): what each returned,
-- for the reaction to go on after it when it runs again for the event.
-- The rows of an event are deleted when its reaction has succeeded.
CREATE TABLE IF NOT EXISTS urdr_steps (
    -- The reactor's name, whatever its partitions.
    reactor text NOT NULL,
    -- The position of the event reacted to.
    position bigint NOT NULL,
    name text NOT NULL,
    -- The full name of the result's message and the result in binary
    -- protobuf; both empty for a step with no result.
    type text NOT NULL,
    data bytea NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (reactor, position, name)
);

-- Deleting a stream deletes the steps of its events by their positions.
CREATE INDEX IF NOT EXISTS urdr_steps_position ON urdr_steps (position);

-- What a projection or reactor partition fails on: an event it stopped
-- on (until resumed), or one it retries. Recording a position at or past
-- the event forgets it.
CREATE TABLE IF NOT EXISTS urdr_failures (
    name text PRIMARY KEY,
    -- The event's position, or 0 when it is not known.
    position bigint NOT NULL,
    error text NOT NULL,
    stopped boolean NOT NULL,
    -- When it began failing at the position, and when it was last reported.
    since timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- What the applications registered, a row for each version of each item:
-- Run records them, and a console reading the database shows them.
CREATE TABLE IF NOT EXISTS urdr_registry (
    -- stream, union, projection, reactor or command.
    kind text NOT NULL,
    -- The item's name, or the union's or command's full name.
    name text NOT NULL,
    -- The SHA-256 of data, in hex.
    digest text NOT NULL,
    -- The urdr.v1 message describing it, in binary protobuf.
    data bytea NOT NULL,
    -- urdr's version in the application that last recorded it.
    version text NOT NULL,
    first_seen_at timestamptz NOT NULL DEFAULT now(),
    last_seen_at timestamptz NOT NULL DEFAULT now(),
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
    name text NOT NULL,
    -- The event to retry, or the one the projection had stopped on.
    position bigint NOT NULL DEFAULT 0,
    actor text NOT NULL DEFAULT '',
    requested_at timestamptz NOT NULL DEFAULT now(),
    -- Until when the process running it claimed it.
    claimed_until timestamptz,
    -- How many times a process claimed it.
    claims integer NOT NULL DEFAULT 0,
    finished_at timestamptz,
    canceled boolean NOT NULL DEFAULT false,
    -- Why it failed; NULL when it succeeded or has not finished.
    error text
);

CREATE INDEX IF NOT EXISTS urdr_requests_pending ON urdr_requests (id) WHERE finished_at IS NULL;

CREATE TABLE IF NOT EXISTS urdr_schedule (
    key text PRIMARY KEY,
    command text NOT NULL,
    data bytea NOT NULL,
    due_at timestamptz NOT NULL,
    -- How many times the command was put off after failing, and until when.
    attempts integer NOT NULL DEFAULT 0,
    retry_at timestamptz,
    -- The W3C traceparent of the reaction that scheduled the command.
    trace_context text NOT NULL DEFAULT '',
    -- What the command carries on to its events.
    caused_by bigint NOT NULL DEFAULT 0,
    correlation_id text NOT NULL DEFAULT '',
    actor text NOT NULL DEFAULT '',
    timer text
);

CREATE INDEX IF NOT EXISTS urdr_schedule_next ON urdr_schedule ((coalesce(retry_at, due_at)));

-- The last change to each reactor's timer: the transaction id and position
-- of the event whose reaction made it. A change from that event or one
-- before it in the order reactors read is ignored, so that reacting to an
-- event again does not undo a later one.
CREATE TABLE IF NOT EXISTS urdr_timers (
    timer text PRIMARY KEY,
    tx_id xid8 NOT NULL,
    position bigint NOT NULL
);

CREATE TABLE IF NOT EXISTS urdr_snapshots (
    stream_type text NOT NULL,
    stream_id text NOT NULL,
    -- The state type's version the snapshot was written for.
    state_version text NOT NULL,
    version bigint NOT NULL,
    data bytea NOT NULL,
    PRIMARY KEY (stream_type, stream_id, state_version)
);

CREATE TABLE IF NOT EXISTS urdr_deleted (
    stream_type text NOT NULL,
    stream_id text NOT NULL,
    deleted_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (stream_type, stream_id)
);

-- Where deleted events were in the order, so that a subscriber or Await can
-- still name them.
CREATE TABLE IF NOT EXISTS urdr_gone (
    position bigint PRIMARY KEY,
    tx_id xid8 NOT NULL
);

-- Columns added after the tables were first created.
ALTER TABLE urdr_events
    ADD COLUMN IF NOT EXISTS command text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS run_id text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS caused_by bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS correlation_id text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS actor text NOT NULL DEFAULT '';
-- The streams of a command on several streams after its first, as
-- [{"type", "id", "version"}].
ALTER TABLE urdr_commands
    ADD COLUMN IF NOT EXISTS others jsonb NOT NULL DEFAULT '[]';
ALTER TABLE urdr_schedule
    ADD COLUMN IF NOT EXISTS caused_by bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS correlation_id text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS actor text NOT NULL DEFAULT '',
    -- The reactor's timer the command is scheduled under; NULL for one a
    -- request scheduled.
    ADD COLUMN IF NOT EXISTS timer text;
CREATE UNIQUE INDEX IF NOT EXISTS urdr_schedule_timer ON urdr_schedule (timer);
ALTER TABLE urdr_timers
    ADD COLUMN IF NOT EXISTS tx_id xid8 NOT NULL DEFAULT '0';
-- Timers last changed before urdr_timers had tx_id get their event's.
UPDATE urdr_timers t SET tx_id = coalesce(
    (SELECT tx_id FROM urdr_events WHERE position = t.position),
    (SELECT tx_id FROM urdr_gone WHERE position = t.position), '0')
WHERE tx_id = '0';

-- The digest of this file, recorded once it ran, so that Migrate runs it
-- again only when it changed.
CREATE TABLE IF NOT EXISTS urdr_schema (
    digest text NOT NULL
);
