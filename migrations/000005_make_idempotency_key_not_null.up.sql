-- Backfill existing NULL idempotency_key so we can set NOT NULL (e.g. use order id)
UPDATE orders
  SET idempotency_key = id::text
  WHERE idempotency_key IS NULL;

ALTER TABLE orders
  ALTER COLUMN idempotency_key SET NOT NULL;
