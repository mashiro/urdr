-- Tables of a release before epochs cannot say which side of a restore they
-- belong to.
DO $$ BEGIN
    IF EXISTS (SELECT FROM pg_attribute WHERE attrelid = to_regclass('urdr_view_generations') AND attnum > 0)
        AND NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid = to_regclass('urdr_view_generations') AND attname = 'epoch') THEN
        RAISE EXCEPTION 'the urdr_view tables are of an earlier version of urdr'
            USING HINT = 'Drop them together with the tables of every tracked View and rebuild the Views under new names.';
    END IF;
END $$;

-- The epoch of each Cell in which this database accepts updates. Restoring the
-- Cell starts another one.
CREATE TABLE IF NOT EXISTS urdr_view_sources (
    source text COLLATE "C" PRIMARY KEY,
    epoch text COLLATE "C" NOT NULL
);

-- The generation of each View that queries read, by the ID of its record below.
CREATE TABLE IF NOT EXISTS urdr_views (
    view text COLLATE "C" PRIMARY KEY,
    public_id text COLLATE "C" NOT NULL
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

-- The final result of each event. A row never changes.
CREATE TABLE IF NOT EXISTS urdr_view_results (
    view text COLLATE "C" NOT NULL,
    generation_id text COLLATE "C" NOT NULL,
    position text COLLATE "C" NOT NULL,
    result text NOT NULL CHECK (result IN ('applied', 'omitted')),
    PRIMARY KEY (view, generation_id, position)
);
