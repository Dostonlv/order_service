CREATE INDEX idx_orders_user_id_idempotency_key ON orders (user_id, idempotency_key);
