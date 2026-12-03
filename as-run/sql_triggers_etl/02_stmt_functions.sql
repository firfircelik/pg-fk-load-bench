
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
  DELETE FROM customer_keys k USING old_rows o WHERE k.customer_key = o.customer_key;
  INSERT INTO customer_keys SELECT customer_key FROM new_rows
    ON CONFLICT (customer_key) DO NOTHING;
  RETURN NULL;
END;
$$;
