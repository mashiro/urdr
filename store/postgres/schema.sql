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

CREATE INDEX IF NOT EXISTS urdr_commands_recorded_at ON urdr_commands USING brin (recorded_at);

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

-- urdr_append is a command's append, in one statement so that it is one
-- round trip, and so that what follows it in the transaction applies only
-- when it succeeded: it fails with SQLSTATE UR002 when the command's key
-- (p_key, NULL when the command has none) is recorded and not older than
-- the retention (p_retention, in microseconds; 0 keeps every outcome),
-- with UR003 in a transaction that is not READ COMMITTED,
-- with UR001 when one of the streams written (p_stream_types, p_stream_ids,
-- those with no event too) was deleted, and with a unique violation of
-- urdr_events_stream_version when a stream has moved on. The events come
-- with their positions, which the process reserved from the identity's
-- sequence (nextval), and are inserted in the order given.
CREATE OR REPLACE FUNCTION urdr_append(
    p_key text, p_type text, p_id text, p_command text, p_version bigint, p_position bigint,
    p_others jsonb, p_retention bigint,
    p_stream_types text[], p_stream_ids text[],
    p_positions bigint[], p_types text[], p_ids text[], p_versions bigint[], p_cases text[], p_data bytea[],
    p_recorded_at timestamptz, p_trace_context text, p_command_name text, p_run_id text, p_caused_by bigint,
    p_correlation_id text, p_actor text)
RETURNS void LANGUAGE plpgsql
-- Its statements' plans depend on no argument's value, and planning them
-- for each call would cost more than running them.
SET plan_cache_mode = force_generic_plan
AS $$
BEGIN
    -- Each statement here sees what was committed when it began, in a
    -- READ COMMITTED transaction: an implicit one (a pipeline's) is of the
    -- session's default level, which may be another.
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'urdr: the transaction is not READ COMMITTED' USING ERRCODE = 'UR003';
    END IF;
    -- The transaction takes its id before the check for deleted streams
    -- begins (the outcome's insert takes it too), so that a Delete that
    -- records a stream deleted after that check began finds this
    -- transaction running once it has committed, and waits for it.
    IF p_key IS NULL THEN
        PERFORM pg_current_xact_id();
    ELSE
        -- Before any event: a concurrent repeat of the command waits here
        -- for this transaction, then finds the key taken.
        IF p_retention = 0 THEN
            INSERT INTO urdr_commands (key, stream_type, stream_id, command, version, position, rejection, others)
            VALUES (p_key, p_type, p_id, p_command, p_version, p_position, NULL, p_others)
            ON CONFLICT (key) DO NOTHING;
        ELSE
            INSERT INTO urdr_commands AS c (key, stream_type, stream_id, command, version, position, rejection, others)
            VALUES (p_key, p_type, p_id, p_command, p_version, p_position, NULL, p_others)
            ON CONFLICT (key) DO UPDATE SET stream_type = excluded.stream_type, stream_id = excluded.stream_id,
                command = excluded.command, version = excluded.version, position = excluded.position,
                rejection = excluded.rejection, others = excluded.others, recorded_at = now()
            WHERE c.recorded_at < now() - p_retention * interval '1 microsecond';
        END IF;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'urdr: the command''s key is already recorded' USING ERRCODE = 'UR002';
        END IF;
    END IF;
    IF EXISTS (SELECT FROM urdr_deleted d JOIN unnest(p_stream_types, p_stream_ids) AS s(stream_type, stream_id)
               ON d.stream_type = s.stream_type AND d.stream_id = s.stream_id) THEN
        RAISE EXCEPTION 'urdr: the stream was deleted' USING ERRCODE = 'UR001';
    END IF;
    INSERT INTO urdr_events (position, stream_type, stream_id, version, event, data, recorded_at, trace_context,
        command, run_id, caused_by, correlation_id, actor)
    OVERRIDING SYSTEM VALUE
    SELECT e.position, e.stream_type, e.stream_id, e.version, e.event, e.data, p_recorded_at, p_trace_context,
        p_command_name, p_run_id, p_caused_by, p_correlation_id, p_actor
    FROM unnest(p_positions, p_types, p_ids, p_versions, p_cases, p_data)
        WITH ORDINALITY AS e(position, stream_type, stream_id, version, event, data, i)
    ORDER BY e.i;
END
$$;

-- urdr_append_one is urdr_append for one stream and one event without a
-- command key: scalar arguments avoid array encoding, unnest and sorting.
CREATE OR REPLACE FUNCTION urdr_append_one(
    p_stream_type text, p_stream_id text, p_position bigint, p_version bigint,
    p_event text, p_data bytea, p_recorded_at timestamptz, p_trace_context text,
    p_command_name text, p_run_id text, p_caused_by bigint,
    p_correlation_id text, p_actor text)
RETURNS void LANGUAGE plpgsql
AS $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'urdr: the transaction is not READ COMMITTED' USING ERRCODE = 'UR003';
    END IF;
    PERFORM pg_current_xact_id();
    IF EXISTS (SELECT 1 FROM urdr_deleted WHERE stream_type = p_stream_type AND stream_id = p_stream_id) THEN
        RAISE EXCEPTION 'urdr: the stream was deleted' USING ERRCODE = 'UR001';
    END IF;
    INSERT INTO urdr_events (position, stream_type, stream_id, version, event, data, recorded_at, trace_context,
        command, run_id, caused_by, correlation_id, actor)
    OVERRIDING SYSTEM VALUE
    VALUES (p_position, p_stream_type, p_stream_id, p_version, p_event, p_data, p_recorded_at, p_trace_context,
        p_command_name, p_run_id, p_caused_by, p_correlation_id, p_actor);
END
$$;

-- urdr_append_one_key is urdr_append_one with a command key.
CREATE OR REPLACE FUNCTION urdr_append_one_key(
    p_key text, p_command text, p_retention bigint,
    p_stream_type text, p_stream_id text, p_position bigint, p_version bigint,
    p_event text, p_data bytea, p_recorded_at timestamptz, p_trace_context text,
    p_command_name text, p_run_id text, p_caused_by bigint,
    p_correlation_id text, p_actor text)
RETURNS void LANGUAGE plpgsql
AS $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'urdr: the transaction is not READ COMMITTED' USING ERRCODE = 'UR003';
    END IF;
    IF p_retention = 0 THEN
        INSERT INTO urdr_commands (key, stream_type, stream_id, command, version, position)
        VALUES (p_key, p_stream_type, p_stream_id, p_command, p_version, p_position)
        ON CONFLICT (key) DO NOTHING;
    ELSE
        INSERT INTO urdr_commands AS c (key, stream_type, stream_id, command, version, position)
        VALUES (p_key, p_stream_type, p_stream_id, p_command, p_version, p_position)
        ON CONFLICT (key) DO UPDATE SET stream_type = excluded.stream_type, stream_id = excluded.stream_id,
            command = excluded.command, version = excluded.version, position = excluded.position,
            rejection = NULL, others = '[]'::jsonb, recorded_at = now()
        WHERE c.recorded_at < now() - p_retention * interval '1 microsecond';
    END IF;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'urdr: the command''s key is already recorded' USING ERRCODE = 'UR002';
    END IF;
    IF EXISTS (SELECT 1 FROM urdr_deleted WHERE stream_type = p_stream_type AND stream_id = p_stream_id) THEN
        RAISE EXCEPTION 'urdr: the stream was deleted' USING ERRCODE = 'UR001';
    END IF;
    INSERT INTO urdr_events (position, stream_type, stream_id, version, event, data, recorded_at, trace_context,
        command, run_id, caused_by, correlation_id, actor)
    OVERRIDING SYSTEM VALUE
    VALUES (p_position, p_stream_type, p_stream_id, p_version, p_event, p_data, p_recorded_at, p_trace_context,
        p_command_name, p_run_id, p_caused_by, p_correlation_id, p_actor);
END
$$;

-- urdr_set_follower records a follower's position compare-and-set, forgets
-- any failure it has passed and reports whether that failure had stopped
-- it. It raises UR004 when another process moved the position, so that a
-- pipelined COMMIT after it does not apply.
CREATE OR REPLACE FUNCTION urdr_set_follower(
    p_name text, p_tx_id xid8, p_position bigint, p_from_tx_id xid8, p_from_position bigint)
RETURNS boolean LANGUAGE plpgsql
SET plan_cache_mode = force_generic_plan
AS $$
DECLARE
    v_recorded boolean;
    v_resumed boolean;
BEGIN
    WITH moved AS (
        UPDATE urdr_projections SET tx_id = p_tx_id, position = p_position
        WHERE name = p_name AND (tx_id, position) = (p_from_tx_id, p_from_position)
        RETURNING 1
    ), made AS (
        INSERT INTO urdr_projections (name, tx_id, position)
        SELECT p_name, p_tx_id, p_position WHERE (p_from_tx_id, p_from_position) = ('0'::xid8, 0::bigint)
        ON CONFLICT (name) DO NOTHING
        RETURNING 1
    ), recorded AS (
        SELECT FROM moved UNION ALL SELECT FROM made
    ), passed AS (
        DELETE FROM urdr_failures f WHERE f.name = p_name AND EXISTS (SELECT FROM recorded) AND NOT EXISTS (
            SELECT FROM urdr_events e WHERE e.position = f.position AND (e.tx_id, e.position) > (p_tx_id, p_position))
        RETURNING stopped
    )
    SELECT EXISTS (SELECT FROM recorded), EXISTS (SELECT FROM passed WHERE stopped)
    INTO v_recorded, v_resumed;
    IF NOT v_recorded THEN
        RAISE EXCEPTION 'urdr: another process moved the position' USING ERRCODE = 'UR004';
    END IF;
    RETURN v_resumed;
END
$$;

-- The digest of this file, recorded once it ran, so that Migrate runs it
-- again only when it changed.
CREATE TABLE IF NOT EXISTS urdr_schema (
    digest text NOT NULL
);
