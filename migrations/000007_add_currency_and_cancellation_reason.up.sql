ALTER TABLE orders
  ADD COLUMN currency VARCHAR(3) NOT NULL DEFAULT 'UZS';

ALTER TABLE orders
  ADD COLUMN cancellation_reason TEXT;
