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
    source text NOT NULL,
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
