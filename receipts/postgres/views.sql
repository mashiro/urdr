-- Tables of an earlier release cannot say which side of a restore they belong
-- to, or which generation may write.
DO $$ BEGIN
    IF EXISTS (SELECT FROM (VALUES ('urdr_view_generations', 'epoch'), ('urdr_views', 'reconciled')) AS needed (tab, col)
        WHERE EXISTS (SELECT FROM pg_attribute WHERE attrelid = to_regclass(tab) AND attnum > 0)
            AND NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid = to_regclass(tab) AND attname = col)) THEN
        RAISE EXCEPTION 'the urdr_view tables are of an earlier version of urdr'
            USING HINT = 'Drop them together with the tables of every tracked View and rebuild the Views as new generations.';
    END IF;
END $$;

-- The epoch of each Cell in which this database accepts updates. Restoring the
-- Cell starts another one.
CREATE TABLE IF NOT EXISTS urdr_view_sources (
    source text COLLATE "C" PRIMARY KEY,
    epoch text COLLATE "C" NOT NULL
);

-- Which generation of each View queries read and which ones may write, by the
-- IDs of their records below. Every update shares a lock on the row of its View,
-- and whoever changes the row waits for them. The last switch stays, so that a
-- call whose answer got lost finds out how it ended.
CREATE TABLE IF NOT EXISTS urdr_views (
    view text COLLATE "C" PRIMARY KEY,
    public_id text COLLATE "C",
    retired text[] COLLATE "C" NOT NULL DEFAULT '{}',
    erasures bigint NOT NULL DEFAULT 0,
    reconciled text COLLATE "C",
    operation text COLLATE "C",
    operation_number bigint NOT NULL DEFAULT 0,
    stage text CHECK (stage IN ('frozen', 'published', 'aborted')),
    from_id text COLLATE "C",
    to_id text COLLATE "C",
    erasures_at_freeze bigint NOT NULL DEFAULT 0
);

-- What each generation applies. A row never changes.
CREATE TABLE IF NOT EXISTS urdr_view_generations (
    view text COLLATE "C" NOT NULL,
    generation text COLLATE "C" NOT NULL,
    id text COLLATE "C" NOT NULL,
    source text COLLATE "C" NOT NULL,
    epoch text COLLATE "C" NOT NULL,
    contract text NOT NULL,
    PRIMARY KEY (view, generation)
);

-- The erasures that the tables of each View have taken in. A restore of this
-- database loses the later ones, which then have to be applied again.
CREATE TABLE IF NOT EXISTS urdr_view_erasures (
    view text COLLATE "C" NOT NULL,
    epoch text COLLATE "C" NOT NULL,
    operation text COLLATE "C" NOT NULL,
    PRIMARY KEY (view, epoch, operation)
);

-- The final result of each event. Only an erasure of its stream changes a row,
-- which then stays, so that a late update does not bring the stream back.
CREATE TABLE IF NOT EXISTS urdr_view_results (
    view text COLLATE "C" NOT NULL,
    generation_id text COLLATE "C" NOT NULL,
    position text COLLATE "C" NOT NULL,
    result text NOT NULL CHECK (result IN ('applied', 'omitted', 'erased')),
    PRIMARY KEY (view, generation_id, position)
);
