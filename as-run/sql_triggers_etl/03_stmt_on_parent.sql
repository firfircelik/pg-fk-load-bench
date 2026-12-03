
CREATE TRIGGER trg_ck_ins_stmt AFTER INSERT ON dim_customer_p
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_ins_stmt();
CREATE TRIGGER trg_ck_del_stmt AFTER DELETE ON dim_customer_p
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_del_stmt();
CREATE TRIGGER trg_ck_upd_stmt AFTER UPDATE ON dim_customer_p
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_upd_stmt();
