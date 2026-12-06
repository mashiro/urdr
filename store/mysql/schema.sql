-- urdr's tables on MySQL, for the default adapter (store/sql). Times
-- are Unix microseconds. Names, ids and keys compare byte by byte and
-- with their trailing spaces (utf8mb4_0900_bin), and are sized so that
-- their indexes stay under InnoDB's 3072 bytes (768 characters); the
-- connections' strict sql_mode refuses a longer value. Every table has a
-- primary key (sql_require_primary_key).

CREATE TABLE IF NOT EXISTS urdr_events (
    position BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    -- The event's place in the order readers read, which the sequencer
    -- gives it once its transaction has committed; NULL until then.
    seq BIGINT NULL,
    stream_type VARCHAR(128) NOT NULL,
    stream_id VARCHAR(512) NOT NULL,
    version BIGINT NOT NULL,
    -- The stream's id on its first event, NULL on the others: MySQL has
    -- no index of some rows only, so urdr_events_streams, for listing
    -- the streams of a type, is on this column, and holds the streams
    -- after the events that have none.
    first_id VARCHAR(512) AS (CASE WHEN version = 1 THEN stream_id END) VIRTUAL,
    -- The event union's case, for reading the table by hand.
    event VARCHAR(255) NOT NULL,
    data LONGBLOB NOT NULL,
    recorded_at BIGINT NOT NULL,
    -- The W3C traceparent of the command that appended the event.
    trace_context VARCHAR(255) NOT NULL DEFAULT '',
    -- Where the event came from: the command message's full name, the
    -- command's run, the event whose reaction sent the command (0 for a
    -- request), the correlation id, and who acted.
    command VARCHAR(512) NOT NULL DEFAULT '',
    run_id VARCHAR(255) NOT NULL DEFAULT '',
    caused_by BIGINT NOT NULL DEFAULT 0,
    correlation_id TEXT NOT NULL,
    actor TEXT NOT NULL,
    UNIQUE KEY urdr_events_seq (seq),
    UNIQUE KEY urdr_events_stream_version (stream_type, stream_id, version),
    KEY urdr_events_streams (stream_type, first_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_bin;

-- The sequencer's one row: the last seq given, the position at or below
-- which every event has a seq (low), and the position at or below which
-- no transaction can still commit an event (safe).
CREATE TABLE IF NOT EXISTS urdr_log (
    id INT NOT NULL PRIMARY KEY,
    seq BIGINT NOT NULL,
    low BIGINT NOT NULL,
    safe BIGINT NOT NULL
) ENGINE = InnoDB;

-- The barrier's generations: a transaction that appends holds the latest
-- row FOR SHARE. A gated row tells it to wait for urdr_gate's row.
CREATE TABLE IF NOT EXISTS urdr_barrier (
    gen BIGINT NOT NULL PRIMARY KEY,
    gated BOOLEAN NOT NULL
) ENGINE = InnoDB;

-- One row, held FOR UPDATE by what adds a generation to the barrier.
CREATE TABLE IF NOT EXISTS urdr_gate (
    id INT NOT NULL PRIMARY KEY
) ENGINE = InnoDB;

-- One row, counting the changes that resume a stopped projection, and
-- the reactors paused and resumed, for the processes' polls.
CREATE TABLE IF NOT EXISTS urdr_resumes (
    id INT NOT NULL PRIMARY KEY,
    n BIGINT NOT NULL
) ENGINE = InnoDB;

CREATE TABLE IF NOT EXISTS urdr_commands (
    command_key VARCHAR(768) NOT NULL PRIMARY KEY,
    stream_type VARCHAR(128) NOT NULL,
    stream_id VARCHAR(512) NOT NULL,
    command VARCHAR(512) NOT NULL,
    version BIGINT NOT NULL,
    position BIGINT NOT NULL,
    -- Binary google.rpc.Status for a rejection; NULL for success.
    rejection MEDIUMBLOB,
    -- The streams after the first, as [{"type", "id", "version"}].
    others TEXT NOT NULL,
    recorded_at BIGINT NOT NULL,
    KEY urdr_commands_recorded_at (recorded_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_bin;

-- The seq, and the position, of the last event each projection or reactor
-- partition passed.
CREATE TABLE IF NOT EXISTS urdr_projections (
    name VARCHAR(255) NOT NULL PRIMARY KEY,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_bin;

-- The version of each projection's tables (WithVersion, and the digest of
-- its WithSchema), recorded when they were created.
CREATE TABLE IF NOT EXISTS urdr_projection_versions (
    name VARCHAR(255) NOT NULL PRIMARY KEY,
    version BIGINT NOT NULL,
    digest VARCHAR(64) NOT NULL
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_bin;

-- A projection's new tables, built apart, being put in place of its old
-- ones: once the tables with the token's mark are there, the version is
-- recorded and, when starts_over is set, the projection's position, the
-- events it skipped and its failure are forgotten; then the row is
-- deleted.
CREATE TABLE IF NOT EXISTS urdr_rebuilds (
    name VARCHAR(255) NOT NULL PRIMARY KEY,
    token VARCHAR(32) NOT NULL,
    starts_over BOOLEAN NOT NULL,
    versioned BOOLEAN NOT NULL,
    version BIGINT NOT NULL,
    digest VARCHAR(64) NOT NULL
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_bin;

-- The names each reactor last recorded its positions under (its own, or
-- its partitions'), as a JSON array, so that repartitioning knows where it
-- was; NULL when none are recorded yet.
CREATE TABLE IF NOT EXISTS urdr_reactors (
    name VARCHAR(255) NOT NULL PRIMARY KEY,
    partitions MEDIUMTEXT
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_bin;

-- The reactors an operator paused: while a reactor's name is here, none
-- of its partitions begins a reaction. paused_at is in Unix microseconds.
CREATE TABLE IF NOT EXISTS urdr_paused (
    name VARCHAR(255) NOT NULL PRIMARY KEY,
    paused_at BIGINT NOT NULL
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS urdr_skipped (
    name VARCHAR(255) NOT NULL,
    position BIGINT NOT NULL,
    error MEDIUMTEXT NOT NULL,
    recorded_at BIGINT NOT NULL,
    PRIMARY KEY (name, position)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_bin;

-- The steps of reactions that are done (urdr.Step): what each returned,
-- for the reaction to go on after it when it runs again for the event.
-- The rows of an event are deleted when its reaction has succeeded. recorded_at is in Unix microseconds.
CREATE TABLE IF NOT EXISTS urdr_steps (
    -- The reactor's name, whatever its partitions.
    reactor VARCHAR(255) NOT NULL,
    -- The position of the event reacted to.
    position BIGINT NOT NULL,
    name VARCHAR(500) NOT NULL,
    -- The full name of the result's message and the result in binary
    -- protobuf; both empty for a step with no result.
    type VARCHAR(512) NOT NULL,
    data LONGBLOB NOT NULL,
    recorded_at BIGINT NOT NULL,
    PRIMARY KEY (reactor, position, name),
    -- Deleting a stream deletes the steps of its events by their
    -- positions.
    KEY urdr_steps_position (position)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_bin;

-- What a projection or reactor partition fails on: an event it stopped
-- on (until resumed), or one it retries. Recording a position at or past
-- the event forgets it.
CREATE TABLE IF NOT EXISTS urdr_failures (
    name VARCHAR(255) NOT NULL PRIMARY KEY,
    -- The event's position, or 0 when it is not known.
    position BIGINT NOT NULL,
    error MEDIUMTEXT NOT NULL,
    stopped BOOLEAN NOT NULL,
    -- When it began failing at the position, and when it was last reported.
    since BIGINT NOT NULL,
    updated_at BIGINT NOT NULL
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_bin;

-- What the applications registered, a row for each version of each item:
-- Run records them, and a console reading the database shows them.
CREATE TABLE IF NOT EXISTS urdr_registry (
    -- stream, union, projection, reactor or command.
    kind VARCHAR(16) NOT NULL,
    -- The item's name, or the union's or command's full name.
    name VARCHAR(512) NOT NULL,
    -- The SHA-256 of data, in hex.
    digest VARCHAR(64) NOT NULL,
    -- The urdr.v1 message describing it, in binary protobuf.
    data LONGBLOB NOT NULL,
    -- urdr's version in the application that last recorded it.
    version VARCHAR(255) NOT NULL,
    first_seen_at BIGINT NOT NULL,
    last_seen_at BIGINT NOT NULL,
    PRIMARY KEY (kind, name, digest)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_bin;

-- Work requested of the processes running the application (rebuilding a
-- projection, retrying a skipped event): the process that runs the named
-- projection or reactor claims and runs it.
CREATE TABLE IF NOT EXISTS urdr_requests (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    -- rebuild or retry; resume, skip_failed, pause or unschedule, done when
    -- made.
    kind VARCHAR(32) NOT NULL,
    -- The projection's or reactor's name, or the key of the command
    -- unscheduled.
    name VARCHAR(768) NOT NULL,
    -- The event to retry, or the one the projection had stopped on.
    position BIGINT NOT NULL DEFAULT 0,
    actor TEXT NOT NULL,
    requested_at BIGINT NOT NULL,
    -- Until when the process running it claimed it.
    claimed_until BIGINT,
    -- How many times a process claimed it.
    claims INT NOT NULL DEFAULT 0,
    finished_at BIGINT,
    canceled BOOLEAN NOT NULL DEFAULT FALSE,
    -- Why it failed; NULL when it succeeded or has not finished.
    error MEDIUMTEXT
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS urdr_schedule (
    command_key VARCHAR(768) NOT NULL PRIMARY KEY,
    command VARCHAR(512) NOT NULL,
    data LONGBLOB NOT NULL,
    due_at BIGINT NOT NULL,
    -- How many times the command was put off after failing, and until
    -- when it is put off or claimed.
    attempts INT NOT NULL DEFAULT 0,
    retry_at BIGINT,
    -- The W3C traceparent of the reaction that scheduled the command.
    trace_context VARCHAR(255) NOT NULL DEFAULT '',
    -- What the command carries on to its events.
    caused_by BIGINT NOT NULL DEFAULT 0,
    correlation_id TEXT NOT NULL,
    actor TEXT NOT NULL,
    -- The reactor's timer the command is scheduled under; NULL for one a
    -- request scheduled.
    timer VARCHAR(768),
    UNIQUE KEY urdr_schedule_timer (timer),
    KEY urdr_schedule_next ((coalesce(retry_at, due_at)))
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_bin;

-- The last change to each reactor's timer: the seq and position of the
-- event whose reaction made it. A change from that event or one read
-- before it is ignored, so that reacting to an event again does not undo
-- a later one.
CREATE TABLE IF NOT EXISTS urdr_timers (
    timer VARCHAR(768) NOT NULL PRIMARY KEY,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS urdr_snapshots (
    stream_type VARCHAR(128) NOT NULL,
    stream_id VARCHAR(512) NOT NULL,
    -- The state type's version the snapshot was written for.
    state_version VARCHAR(64) NOT NULL,
    version BIGINT NOT NULL,
    data LONGBLOB NOT NULL,
    PRIMARY KEY (stream_type, stream_id, state_version)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS urdr_deleted (
    stream_type VARCHAR(128) NOT NULL,
    stream_id VARCHAR(512) NOT NULL,
    deleted_at BIGINT NOT NULL,
    PRIMARY KEY (stream_type, stream_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_bin;

-- Where deleted events were in the order, so that a subscriber or Await can
-- still name them.
CREATE TABLE IF NOT EXISTS urdr_gone (
    position BIGINT NOT NULL PRIMARY KEY,
    seq BIGINT NOT NULL
) ENGINE = InnoDB;
