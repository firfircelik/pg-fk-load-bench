#!/usr/bin/env python3
"""PG 19.0: beat the partitioned-parent FK fast-path skip. One run, n=3."""
import subprocess, re, json, time, os, sys, random

B = "/workspace/linkedin/bench-2026-12-03"
D = "/tmp/b1203"
PORT = 54190
BIN = f"{B}/pg-19.0/bin"
COLS = "sale_id bigint, date_key int, store_key int, product_key int, customer_key bigint, qty int, amount numeric(12,2)"
CSV = "/tmp/b1203/data/sales.csv"
CSV_SORT = "/tmp/b1203/data/sales_by_cust.csv"
CSV_ORPH = "/tmp/b1203/data/orphans_1000.csv"
OUT = open(f"{B}/logs/runs_fastpath.jsonl", "w")

def rec(**k):
    k["ts"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    line = json.dumps(k)
    print(line, flush=True)
    OUT.write(line + "\n")
    OUT.flush()

def pgctl(a):
    subprocess.run([f"{BIN}/pg_ctl", "-D", f"{D}/data-19.0", "-l", f"{B}/logs/server-19.0.log", "-w", a],
                   check=True, capture_output=True)

def psql(sql, check=True):
    r = subprocess.run([f"{BIN}/psql", "-X", "-v", "ON_ERROR_STOP=1", "-p", str(PORT), "-h", "/tmp", "-d", "bench", "-q"],
                       input=sql, text=True, capture_output=True)
    if check and r.returncode:
        raise SystemExit(r.stderr)
    return r

def timed(sql):
    r = psql("\\timing on\n" + sql + "\n\\timing off\n")
    ms = [float(x) for x in re.findall(r"Time: ([\d.]+) ms", r.stdout)]
    return r.stdout, ms

def prewarm():
    psql("SELECT pg_prewarm(c) FROM unnest(array['dim_date','dim_store','dim_product','dim_customer',"
         "'dim_customer_p_0','dim_customer_p_1','dim_customer_p_2','dim_customer_p_3',"
         "'dim_customer_p_4','dim_customer_p_5','dim_customer_p_6','dim_customer_p_7',"
         "'dim_date_pkey','dim_store_pkey','dim_product_pkey','dim_customer_pkey','stage_sales']) c;"
         "SELECT pg_prewarm(indexrelid::regclass::text) FROM pg_index WHERE indrelid::regclass::text LIKE 'dim_customer_p_%';")

def drop_fact():
    psql("DROP TABLE IF EXISTS fact_sales;")

def copy_ms(create_sql, csv=CSV):
    drop_fact()
    psql(create_sql + " CHECKPOINT;")
    o, ms = timed(f"COPY fact_sales FROM '{csv}' WITH (FORMAT csv); SELECT 'ROWS='||count(*) FROM fact_sales;")
    n = int(re.findall(r"ROWS=(\d+)", o)[-1])
    return ms[0], n

# ----- start -----
pgctl("start")
prewarm()

# Orphan CSV: 1000 rows, keys that do not exist
psql(r"""
COPY (
  SELECT 9000000000+g, 20200101, 1, 1, 9000000000+g, 1, 1.00
  FROM generate_series(1,1000) g
) TO '/tmp/b1203/data/orphans_1000.csv' WITH (FORMAT csv);
""")

# D: pre-sort input by customer_key (5th field). Time once, not part of COPY.
t0 = time.perf_counter()
subprocess.run(["sort", "-t,", "-k5,5n", "-o", CSV_SORT, CSV], check=True)
sort_ms = (time.perf_counter() - t0) * 1000
rec(kind="sort_csv", ms=round(sort_ms, 3), note="sort -t, -k5,5n of the 5M-row CSV")

# B: shadow table populate + triggers
psql("DROP TABLE IF EXISTS fact_sales; DROP TABLE IF EXISTS customer_keys CASCADE;")
psql("CREATE TABLE customer_keys (customer_key bigint PRIMARY KEY);")
o, ms = timed("INSERT INTO customer_keys SELECT customer_key FROM dim_customer_p; SELECT 'N='||count(*) FROM customer_keys;")
nkeys = int(re.findall(r"N=(\d+)", o)[-1])
rec(kind="shadow_populate", ms=ms[0], rows=nkeys, note="INSERT INTO customer_keys SELECT customer_key FROM dim_customer_p")
psql("SELECT pg_prewarm('customer_keys'); SELECT pg_prewarm('customer_keys_pkey');")

psql(r"""
CREATE OR REPLACE FUNCTION customer_keys_ins() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO customer_keys VALUES (NEW.customer_key); RETURN NEW; END; $$;
CREATE OR REPLACE FUNCTION customer_keys_del() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN DELETE FROM customer_keys WHERE customer_key = OLD.customer_key; RETURN OLD; END; $$;
CREATE OR REPLACE FUNCTION customer_keys_upd() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.customer_key IS DISTINCT FROM OLD.customer_key THEN
    DELETE FROM customer_keys WHERE customer_key = OLD.customer_key;
    INSERT INTO customer_keys VALUES (NEW.customer_key);
  END IF;
  RETURN NEW;
END; $$;
DROP TRIGGER IF EXISTS trg_ck_ins ON dim_customer_p;
DROP TRIGGER IF EXISTS trg_ck_del ON dim_customer_p;
DROP TRIGGER IF EXISTS trg_ck_upd ON dim_customer_p;
CREATE TRIGGER trg_ck_ins AFTER INSERT ON dim_customer_p FOR EACH ROW EXECUTE FUNCTION customer_keys_ins();
CREATE TRIGGER trg_ck_del AFTER DELETE ON dim_customer_p FOR EACH ROW EXECUTE FUNCTION customer_keys_del();
CREATE TRIGGER trg_ck_upd AFTER UPDATE OF customer_key ON dim_customer_p FOR EACH ROW EXECUTE FUNCTION customer_keys_upd();
""")

# 100k dim insert with trigger, then without, then cleanup
o, ms = timed("""
INSERT INTO dim_customer_p SELECT g, 'tmp_'||g, 'seg_0' FROM generate_series(2000001, 2100000) g;
SELECT 'N='||count(*) FROM dim_customer_p WHERE customer_key BETWEEN 2000001 AND 2100000;
""")
rec(kind="dim_insert_100k_with_trigger", ms=ms[0], rows=100000)
psql("DELETE FROM dim_customer_p WHERE customer_key BETWEEN 2000001 AND 2100000;")  # trigger clears shadow
psql("ALTER TABLE dim_customer_p DISABLE TRIGGER trg_ck_ins;")
o, ms = timed("INSERT INTO dim_customer_p SELECT g, 'tmp_'||g, 'seg_0' FROM generate_series(2100001, 2200000) g;")
rec(kind="dim_insert_100k_no_trigger", ms=ms[0], rows=100000)
psql("DELETE FROM dim_customer_p WHERE customer_key BETWEEN 2100001 AND 2200000;")
psql("ALTER TABLE dim_customer_p ENABLE TRIGGER trg_ck_ins;")
# shadow should still be 2M
o = psql("SELECT 'N='||count(*) FROM customer_keys;").stdout
rec(kind="shadow_rows_after_100k_cleanup", rows=int(re.findall(r"N=(\d+)", o)[-1]))

DDL = {
    "A_partref": f"CREATE TABLE fact_sales({COLS}, CONSTRAINT fk_cust FOREIGN KEY (customer_key) REFERENCES dim_customer_p);",
    "B_shadow":  f"CREATE TABLE fact_sales({COLS}, CONSTRAINT fk_cust FOREIGN KEY (customer_key) REFERENCES customer_keys);",
    "C1_notvalid_during": f"CREATE TABLE fact_sales({COLS}, CONSTRAINT fk_cust FOREIGN KEY (customer_key) REFERENCES dim_customer_p NOT VALID);",
    "D_sorted_partref": f"CREATE TABLE fact_sales({COLS}, CONSTRAINT fk_cust FOREIGN KEY (customer_key) REFERENCES dim_customer_p);",
}
csv_for = {"A_partref": CSV, "B_shadow": CSV, "C1_notvalid_during": CSV, "D_sorted_partref": CSV_SORT}

cells = [(var, r) for var in DDL for r in range(3)]
random.seed(20261204)
random.shuffle(cells)
for var, r in cells:
    ms, n = copy_ms(DDL[var], csv_for[var])
    rec(kind="load", variant=var, load="copy", rep=r, ms=ms, rows=n)

# C2: no FK during COPY, then ADD FK NOT VALID, then VALIDATE (partitioned parent)
for r in range(3):
    drop_fact()
    psql(f"CREATE TABLE fact_sales({COLS}); CHECKPOINT;")
    o, ms = timed(f"COPY fact_sales FROM '{CSV}' WITH (FORMAT csv);")
    copy_t = ms[0]
    o, ms = timed("ALTER TABLE fact_sales ADD CONSTRAINT fk_cust FOREIGN KEY (customer_key) REFERENCES dim_customer_p NOT VALID;")
    add_t = ms[0]
    o, ms = timed("ALTER TABLE fact_sales VALIDATE CONSTRAINT fk_cust;")
    val_t = ms[0]
    rec(kind="load", variant="C2_copy_add_notvalid_validate", load="copy+add_not_valid+validate",
        rep=r, copy_ms=copy_t, add_not_valid_ms=add_t, validate_ms=val_t, ms=copy_t+add_t+val_t, rows=5000000)

# ----- correctness -----
def try_copy(create_sql, csv, label):
    drop_fact()
    psql(create_sql)
    r = psql("\\timing on\n" + f"COPY fact_sales FROM '{csv}' WITH (FORMAT csv);" + "\n\\timing off\n", check=False)
    ok = r.returncode == 0
    err = (r.stderr or "")[-400:]
    rec(kind="correctness_orphan_batch", variant=label, rejected=not ok, returncode=r.returncode,
        err=err.strip()[:300], note="1000 orphan customer_keys")
    return not ok

try_copy(DDL["A_partref"], CSV_ORPH, "A_partref")
try_copy(DDL["B_shadow"], CSV_ORPH, "B_shadow")
try_copy(DDL["C1_notvalid_during"], CSV_ORPH, "C1_notvalid_during")
try_copy(DDL["D_sorted_partref"], CSV_ORPH, "D_sorted_partref")

# C2: load 1000 orphans with no FK, then ADD/VALIDATE should fail
drop_fact()
psql(f"CREATE TABLE fact_sales({COLS});")
r = psql(f"COPY fact_sales FROM '{CSV_ORPH}' WITH (FORMAT csv);")
rec(kind="correctness_orphan_batch", variant="C2_copy_no_fk", rejected=False, rows=1000,
    note="orphans land when no FK is present")
r = psql("ALTER TABLE fact_sales ADD CONSTRAINT fk_cust FOREIGN KEY (customer_key) REFERENCES dim_customer_p NOT VALID;", check=False)
# NOT VALID should skip the scan of existing rows, so ADD may succeed; VALIDATE should fail
rec(kind="correctness_orphan_batch", variant="C2_add_not_valid", rejected=r.returncode != 0,
    returncode=r.returncode, err=(r.stderr or "").strip()[-300:],
    note="ADD FK NOT VALID on 1000 already-loaded orphans")
r = psql("ALTER TABLE fact_sales VALIDATE CONSTRAINT fk_cust;", check=False)
rec(kind="correctness_orphan_batch", variant="C2_validate", rejected=r.returncode != 0,
    returncode=r.returncode, err=(r.stderr or "").strip()[-300:],
    note="VALIDATE CONSTRAINT after NOT VALID add on 1000 orphans")

# B concurrent delete: two sessions during a small COPY of valid keys
# Prepare a 20k-row slice of real keys (from stage) so the race is observable.
psql(r"""
COPY (SELECT * FROM stage_sales WHERE sale_id BETWEEN 1 AND 20000) TO '/tmp/b1203/data/batch20k.csv' WITH (FORMAT csv);
""")
# Pick 200 keys from that slice to delete mid-COPY.
keys = psql("SELECT string_agg(customer_key::text, ',') FROM (SELECT DISTINCT customer_key FROM stage_sales WHERE sale_id BETWEEN 1 AND 20000 LIMIT 200) s;").stdout.strip()

drop_fact()
psql(DDL["B_shadow"] + " CHECKPOINT;")

copy_proc = subprocess.Popen(
    [f"{BIN}/psql", "-X", "-v", "ON_ERROR_STOP=1", "-p", str(PORT), "-h", "/tmp", "-d", "bench", "-c",
     "COPY fact_sales FROM '/tmp/b1203/data/batch20k.csv' WITH (FORMAT csv);"],
    text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
# brief pause so COPY is in flight, then delete from the partitioned dim (trigger tries to maintain shadow)
time.sleep(0.05)
del_r = psql(f"DELETE FROM dim_customer_p WHERE customer_key IN ({keys}) RETURNING customer_key;", check=False)
copy_out, copy_err = copy_proc.communicate()
rec(kind="correctness_concurrent_delete",
    copy_returncode=copy_proc.returncode,
    copy_err=(copy_err or "").strip()[-400:],
    copy_out=(copy_out or "").strip()[-200:],
    delete_returncode=del_r.returncode,
    delete_err=(del_r.stderr or "").strip()[-400:],
    delete_out=(del_r.stdout or "").strip()[-200:],
    note="DELETE 200 dim_customer_p keys while COPY 20k valid rows into fact FK'd to customer_keys")

# After the race, measure desync if any, then restore dim rows from dim_customer (plain copy still has them)
o = psql("""
SELECT 'FACT='||(SELECT count(*) FROM fact_sales),
       'SHADOW='||(SELECT count(*) FROM customer_keys),
       'DIM_P='||(SELECT count(*) FROM dim_customer_p),
       'FACT_ORPHAN_VS_DIM='||(SELECT count(*) FROM fact_sales f WHERE NOT EXISTS (SELECT 1 FROM dim_customer_p d WHERE d.customer_key=f.customer_key)),
       'FACT_ORPHAN_VS_SHADOW='||(SELECT count(*) FROM fact_sales f WHERE NOT EXISTS (SELECT 1 FROM customer_keys k WHERE k.customer_key=f.customer_key)),
       'DIM_MISSING_FROM_SHADOW='||(SELECT count(*) FROM dim_customer_p d WHERE NOT EXISTS (SELECT 1 FROM customer_keys k WHERE k.customer_key=d.customer_key)),
       'SHADOW_MISSING_FROM_DIM='||(SELECT count(*) FROM customer_keys k WHERE NOT EXISTS (SELECT 1 FROM dim_customer_p d WHERE d.customer_key=k.customer_key));
""").stdout
rec(kind="correctness_concurrent_delete_aftermath", raw=o.strip())

# Restore dim_customer_p and shadow from dim_customer (plain table was not touched)
psql("""
DROP TABLE IF EXISTS fact_sales;
-- put back any dim rows removed
INSERT INTO dim_customer_p
SELECT c.* FROM dim_customer c
WHERE NOT EXISTS (SELECT 1 FROM dim_customer_p p WHERE p.customer_key=c.customer_key);
-- rebuild shadow to a known-good state
TRUNCATE customer_keys;
INSERT INTO customer_keys SELECT customer_key FROM dim_customer_p;
""")
o = psql("SELECT 'DIM_P='||count(*) FROM dim_customer_p; SELECT 'SHADOW='||count(*) FROM customer_keys;").stdout
rec(kind="restore", raw=o.strip())

# One more concurrent case, documented separately: delete from dim AFTER a successful B load
# (fact already references keys). Trigger delete from shadow should fail; dim and shadow desync.
drop_fact()
psql(DDL["B_shadow"])
psql("COPY fact_sales FROM '/tmp/b1203/data/batch20k.csv' WITH (FORMAT csv);")
one_key = psql("SELECT customer_key FROM fact_sales LIMIT 1;").stdout.strip()
r = psql(f"DELETE FROM dim_customer_p WHERE customer_key = {one_key};", check=False)
o = psql(f"""
SELECT 'DEL_RC_PLACEHOLDER' ;
SELECT 'IN_DIM='||EXISTS (SELECT 1 FROM dim_customer_p WHERE customer_key={one_key}),
       'IN_SHADOW='||EXISTS (SELECT 1 FROM customer_keys WHERE customer_key={one_key}),
       'IN_FACT='||EXISTS (SELECT 1 FROM fact_sales WHERE customer_key={one_key});
""").stdout
rec(kind="correctness_delete_after_load",
    key=one_key,
    delete_returncode=r.returncode,
    delete_err=(r.stderr or "").strip()[-400:],
    state=o.strip(),
    note="DELETE one in-use key from dim_customer_p after a successful B load")

# Restore again
psql("""
DROP TABLE IF EXISTS fact_sales;
INSERT INTO dim_customer_p
SELECT c.* FROM dim_customer c
WHERE NOT EXISTS (SELECT 1 FROM dim_customer_p p WHERE p.customer_key=c.customer_key);
TRUNCATE customer_keys;
INSERT INTO customer_keys SELECT customer_key FROM dim_customer_p;
""")

pgctl("stop")
OUT.close()
print("FASTPATH_DONE", flush=True)
