CREATE TABLE IF NOT EXISTS processed_events (
    event_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    consumer_group TEXT NOT NULL DEFAULT 'order-processor-group'
);

CREATE INDEX IF NOT EXISTS idx_processed_events_order_id ON processed_events(order_id);
