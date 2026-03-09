ALTER TABLE order_items
  ADD COLUMN subtotal NUMERIC(10, 2);

UPDATE order_items
  SET subtotal = unit_price * quantity;

ALTER TABLE order_items
  ALTER COLUMN subtotal SET NOT NULL;
