-- The rows of generation v1 of the order list. Only its handler writes them.
CREATE TABLE IF NOT EXISTS order_list_v1 (
    order_id text COLLATE "C" PRIMARY KEY,
    email text NOT NULL,
    total_cents bigint NOT NULL,
    confirmed boolean NOT NULL
);
CREATE INDEX IF NOT EXISTS order_list_v1_email ON order_list_v1 (email, order_id);
