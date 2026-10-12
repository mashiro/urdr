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
    CONSTRAINT urdr_events_stream_version UNIQUE (stream_type, stream_id, version)
);

CREATE INDEX IF NOT EXISTS urdr_events_order ON urdr_events (tx_id, position);

CREATE TABLE IF NOT EXISTS urdr_commands (
    key text PRIMARY KEY,
    stream_type text NOT NULL,
    stream_id text NOT NULL,
    command text NOT NULL,
    version bigint NOT NULL,
    position bigint NOT NULL,
    -- 0 when the command was accepted, else its Connect error code.
    code integer NOT NULL,
    message text NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS urdr_commands_recorded_at ON urdr_commands (recorded_at);

CREATE TABLE IF NOT EXISTS urdr_projections (
    name text PRIMARY KEY,
    tx_id xid8 NOT NULL,
    position bigint NOT NULL
);

CREATE TABLE IF NOT EXISTS urdr_skipped (
    name text NOT NULL,
    position bigint NOT NULL,
    error text NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (name, position)
);

CREATE TABLE IF NOT EXISTS urdr_schedule (
    key text PRIMARY KEY,
    command text NOT NULL,
    data bytea NOT NULL,
    due_at timestamptz NOT NULL
);

CREATE INDEX IF NOT EXISTS urdr_schedule_due ON urdr_schedule (due_at);

CREATE TABLE IF NOT EXISTS urdr_snapshots (
    stream_type text NOT NULL,
    stream_id text NOT NULL,
    -- The state type's version the snapshot was written for.
    state_version text NOT NULL,
    version bigint NOT NULL,
    data bytea NOT NULL,
    PRIMARY KEY (stream_type, stream_id, state_version)
);

CREATE TABLE IF NOT EXISTS urdr_subject_keys (
    subject text PRIMARY KEY,
    key bytea NOT NULL
);

-- The streams holding each subject's data; kept after the subject is
-- forgotten, so those streams are no longer snapshotted.
CREATE TABLE IF NOT EXISTS urdr_subject_streams (
    subject text NOT NULL,
    stream_type text NOT NULL,
    stream_id text NOT NULL,
    PRIMARY KEY (subject, stream_type, stream_id)
);
