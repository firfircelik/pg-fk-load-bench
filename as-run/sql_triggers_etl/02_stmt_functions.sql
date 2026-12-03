
CREATE OR REPLACE FUNCTION customer_keys_ins_stmt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO customer_keys SELECT customer_key FROM new_rows;
  RETURN NULL;
END;
$$;
CREATE OR REPLACE FUNCTION customer_keys_del_stmt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  DELETE FROM customer_keys k USING old_rows o WHERE k.customer_key = o.customer_key;
  RETURN NULL;
END;
$$;
CREATE OR REPLACE FUNCTION customer_keys_upd_stmt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  -- Only move keys that actually changed. A non-key update must not
  -- delete/reinsert the shadow row (which would conflict with an in-use fact FK).
  DELETE FROM customer_keys k
  USING old_rows o
  WHERE k.customer_key = o.customer_key
    AND NOT EXISTS (
      SELECT 1 FROM new_rows n WHERE n.customer_key = o.customer_key
    );
  INSERT INTO customer_keys
  SELECT n.customer_key FROM new_rows n
  WHERE NOT EXISTS (
    SELECT 1 FROM old_rows o WHERE o.customer_key = n.customer_key
  )
  ON CONFLICT (customer_key) DO NOTHING;
  RETURN NULL;
END;
$$;
