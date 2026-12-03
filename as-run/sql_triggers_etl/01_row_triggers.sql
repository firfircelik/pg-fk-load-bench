
CREATE OR REPLACE FUNCTION customer_keys_ins() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO customer_keys VALUES (NEW.customer_key);
  RETURN NEW;
END;
$$;
CREATE OR REPLACE FUNCTION customer_keys_del() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  DELETE FROM customer_keys WHERE customer_key = OLD.customer_key;
  RETURN OLD;
END;
$$;
CREATE OR REPLACE FUNCTION customer_keys_upd() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.customer_key IS DISTINCT FROM OLD.customer_key THEN
    DELETE FROM customer_keys WHERE customer_key = OLD.customer_key;
    INSERT INTO customer_keys VALUES (NEW.customer_key);
  END IF;
  RETURN NEW;
END;
$$;
CREATE TRIGGER trg_ck_ins AFTER INSERT ON dim_customer_p
  FOR EACH ROW EXECUTE FUNCTION customer_keys_ins();
CREATE TRIGGER trg_ck_del AFTER DELETE ON dim_customer_p
  FOR EACH ROW EXECUTE FUNCTION customer_keys_del();
CREATE TRIGGER trg_ck_upd AFTER UPDATE OF customer_key ON dim_customer_p
  FOR EACH ROW EXECUTE FUNCTION customer_keys_upd();
