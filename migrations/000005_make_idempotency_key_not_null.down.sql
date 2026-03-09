ALTER TABLE orders
  ALTER COLUMN idempotency_key DROP NOT NULL;
