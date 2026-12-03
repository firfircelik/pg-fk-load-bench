
CREATE TRIGGER trg_ck_ins_stmt AFTER INSERT ON dim_customer_p_0
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_ins_stmt();
CREATE TRIGGER trg_ck_del_stmt AFTER DELETE ON dim_customer_p_0
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_del_stmt();
CREATE TRIGGER trg_ck_upd_stmt AFTER UPDATE ON dim_customer_p_0
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_upd_stmt();


CREATE TRIGGER trg_ck_ins_stmt AFTER INSERT ON dim_customer_p_1
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_ins_stmt();
CREATE TRIGGER trg_ck_del_stmt AFTER DELETE ON dim_customer_p_1
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_del_stmt();
CREATE TRIGGER trg_ck_upd_stmt AFTER UPDATE ON dim_customer_p_1
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_upd_stmt();


CREATE TRIGGER trg_ck_ins_stmt AFTER INSERT ON dim_customer_p_2
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_ins_stmt();
CREATE TRIGGER trg_ck_del_stmt AFTER DELETE ON dim_customer_p_2
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_del_stmt();
CREATE TRIGGER trg_ck_upd_stmt AFTER UPDATE ON dim_customer_p_2
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_upd_stmt();


CREATE TRIGGER trg_ck_ins_stmt AFTER INSERT ON dim_customer_p_3
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_ins_stmt();
CREATE TRIGGER trg_ck_del_stmt AFTER DELETE ON dim_customer_p_3
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_del_stmt();
CREATE TRIGGER trg_ck_upd_stmt AFTER UPDATE ON dim_customer_p_3
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_upd_stmt();


CREATE TRIGGER trg_ck_ins_stmt AFTER INSERT ON dim_customer_p_4
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_ins_stmt();
CREATE TRIGGER trg_ck_del_stmt AFTER DELETE ON dim_customer_p_4
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_del_stmt();
CREATE TRIGGER trg_ck_upd_stmt AFTER UPDATE ON dim_customer_p_4
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_upd_stmt();


CREATE TRIGGER trg_ck_ins_stmt AFTER INSERT ON dim_customer_p_5
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_ins_stmt();
CREATE TRIGGER trg_ck_del_stmt AFTER DELETE ON dim_customer_p_5
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_del_stmt();
CREATE TRIGGER trg_ck_upd_stmt AFTER UPDATE ON dim_customer_p_5
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_upd_stmt();


CREATE TRIGGER trg_ck_ins_stmt AFTER INSERT ON dim_customer_p_6
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_ins_stmt();
CREATE TRIGGER trg_ck_del_stmt AFTER DELETE ON dim_customer_p_6
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_del_stmt();
CREATE TRIGGER trg_ck_upd_stmt AFTER UPDATE ON dim_customer_p_6
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_upd_stmt();


CREATE TRIGGER trg_ck_ins_stmt AFTER INSERT ON dim_customer_p_7
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_ins_stmt();
CREATE TRIGGER trg_ck_del_stmt AFTER DELETE ON dim_customer_p_7
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_del_stmt();
CREATE TRIGGER trg_ck_upd_stmt AFTER UPDATE ON dim_customer_p_7
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_upd_stmt();
